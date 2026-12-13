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
    /// Returns a page of members and the current membership revision.
    public func getClusterMembersPage(query: PageQuery = PageQuery()) async throws -> ClusterMembers {
        let lineage = try await requireAuthenticated()
        let body = try await send(.getClusterMembers, Requests.listPage(query: query), lineage: lineage)
        return try Responses.clusterMembers(body[...])
    }

    /// Reads status by operation, active operation or nonzero request ID. Maintenance assessments come from the metadata primary.
    public func getClusterOperation(selector: ClusterOperationSelector, query: PageQuery = PageQuery()) async throws -> ClusterOperation {
        let deadline = ContinuousClock.now + core.configuration.requestTimeout
        let lineage = try await requireAuthenticated(within: deadline)
        let payload = try Requests.clusterOperation(selector: selector, query: query)
        let reply = try await core.exchangeWithCommit(code: CommandCode.getClusterOperation.rawValue, payload: payload, deadline: deadline, lineage: lineage)
        let operation = try Responses.clusterOperation(reply.body[...], version: reply.version)
        guard operation.kind == .maintenance, operation.observation.observerRole == .backup else { return operation }
        return try await core.pollRouter.clusterOperationOnPrimary(payload, lineage: lineage, coordinator: core, deadline: deadline)
    }

    /// Admits a learner using a 32-byte grant verifier and a replica port. The optional slot is in 0...31. Expiry is in Unix microseconds, in the future and at most seven days from server time.
    /// Retry with the same nonzero request ID, expected revision and arguments.
    public func admitClusterNode(
        requestID: UInt128Value, expectedRevision: UInt64,
        requestedSlot: UInt8? = nil, endpoint: ClusterNodeEndpoint, rack: String? = nil, grantVerifier: [UInt8], expiresAt: UInt64
    ) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .admitClusterNode(requestedSlot: requestedSlot, endpoint: endpoint, rack: rack, grantVerifier: grantVerifier, expiresAt: expiresAt))
    }

    /// Cancels an operation by its operation ID while its phase permits cancellation.
    /// Retry with the same nonzero request ID, expected revision and arguments.
    public func cancelClusterOperation(requestID: UInt128Value, expectedRevision: UInt64, operationID: UInt64) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .cancelClusterOperation(operationID: operationID))
    }

    /// Moves a partition to 1 to 32 target nodes. IDs are in 0...31 and the primary must be a target.
    /// Retry with the same nonzero request ID, expected revision and arguments.
    public func moveClusterPartition(
        requestID: UInt128Value, expectedRevision: UInt64,
        streamID: UInt32, topicID: UInt32, partitionID: UInt32, targetNodes: [UInt8], primaryNode: UInt8
    ) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .moveClusterPartition(streamID: streamID, topicID: topicID, partitionID: partitionID, targetNodes: targetNodes, primaryNode: primaryNode))
    }

    /// Evacuates the node with the given ID in 0...31.
    /// Retry with the same nonzero request ID, expected revision and arguments.
    public func evacuateClusterNode(requestID: UInt128Value, expectedRevision: UInt64, nodeID: UInt8) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .evacuateClusterNode(nodeID: nodeID))
    }

    /// Redistributes copies across 1 to 32 nodes with IDs in 0...31.
    /// Retry with the same nonzero request ID, expected revision and arguments.
    public func redistributeClusterNodes(requestID: UInt128Value, expectedRevision: UInt64, nodeIDs: [UInt8]) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .redistributeClusterNodes(nodeIDs: nodeIDs))
    }

    /// Replaces a node with a distinct spare. Both IDs are in 0...31.
    /// Retry with the same nonzero request ID, expected revision and arguments.
    public func replaceClusterNode(requestID: UInt128Value, expectedRevision: UInt64, nodeID: UInt8, spareNodeID: UInt8) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .replaceClusterNode(nodeID: nodeID, spareNodeID: spareNodeID))
    }

    /// Opens a maintenance window for a node with an ID in 0...31.
    /// Retry with the same nonzero request ID, expected revision and arguments.
    public func maintainClusterNode(requestID: UInt128Value, expectedRevision: UInt64, nodeID: UInt8) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .maintainClusterNode(nodeID: nodeID))
    }

    /// Promotes 1 to 32 metadata voters. Node and primary IDs are in 0...31.
    /// Retry with the same nonzero request ID, expected revision and arguments.
    public func promoteMetadataVoters(requestID: UInt128Value, expectedRevision: UInt64, nodes: [UInt8], primaryNode: UInt8) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .promoteMetadataVoters(nodes: nodes, primaryNode: primaryNode))
    }

    /// Removes a voter and names a remaining primary. Both IDs are in 0...31.
    /// Retry with the same nonzero request ID, expected revision and arguments.
    public func removeMetadataVoter(requestID: UInt128Value, expectedRevision: UInt64, node: UInt8, primaryNode: UInt8) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .removeMetadataVoter(node: node, primaryNode: primaryNode))
    }

    /// Requests activation from the current release level to the target level.
    /// Retry with the same nonzero request ID, expected revision and arguments.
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
