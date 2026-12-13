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

enum ClusterAction: Sendable {
    case admitClusterNode(requestedSlot: UInt8?, endpoint: ClusterNodeEndpoint, rack: String?, grantVerifier: [UInt8], expiresAt: UInt64)
    case cancelClusterOperation(operationID: UInt64)
    case moveClusterPartition(streamID: UInt32, topicID: UInt32, partitionID: UInt32, targetNodes: [UInt8], primaryNode: UInt8)
    case evacuateClusterNode(nodeID: UInt8)
    case redistributeClusterNodes(nodeIDs: [UInt8])
    case replaceClusterNode(nodeID: UInt8, spareNodeID: UInt8)
    case maintainClusterNode(nodeID: UInt8)
    case promoteMetadataVoters(nodes: [UInt8], primaryNode: UInt8)
    case removeMetadataVoter(node: UInt8, primaryNode: UInt8)
    case activateRelease(sourceLevel: UInt32, targetLevel: UInt32)
}

extension Requests {
    static func clusterOperation(selector: ClusterOperationSelector, query: PageQuery) throws -> [UInt8] {
        var writer = ByteWriter()
        switch selector {
        case .active:
            writer.write(UInt8(0))
        case .operation(let id):
            writer.write(UInt8(1))
            writer.write(id)
        case .request(let requestID):
            guard !requestID.isZero else { throw IggyError(.invalidCommand, context: "requestID must be nonzero") }
            writer.write(UInt8(2))
            writer.write(requestID)
        }
        writer.write(try listPage(query: query))
        return writer.bytes
    }

    static func manageCluster(requestID: UInt128Value, expectedRevision: UInt64, action: ClusterAction) throws -> [UInt8] {
        guard !requestID.isZero else { throw IggyError(.invalidCommand, context: "requestID must be nonzero") }
        var writer = ByteWriter()
        writer.write(requestID)
        writer.write(expectedRevision)
        switch action {
        case .admitClusterNode(let requestedSlot, let endpoint, let rack, let grantVerifier, let expiresAt):
            writer.write(UInt8(1))
            if let requestedSlot {
                try writer.writeNode(requestedSlot, field: "requestedSlot")
            } else {
                writer.write(UInt8.max)
            }
            try writer.writeName(validatedWireName(endpoint.name))
            try writer.writeName(validatedWireName(endpoint.ip))
            writer.write(endpoint.tcp)
            writer.write(endpoint.quic)
            writer.write(endpoint.http)
            writer.write(endpoint.websocket)
            writer.write(endpoint.replica)
            if let rack {
                try writer.writeName(validatedWireName(rack))
            } else {
                writer.write(UInt8(0))
            }
            guard grantVerifier.count == 32 else { throw IggyError(.invalidFormat, context: "grantVerifier must contain 32 bytes") }
            writer.write(grantVerifier)
            writer.write(expiresAt)
        case .cancelClusterOperation(let operationID):
            writer.write(UInt8(2))
            writer.write(operationID)
        case .moveClusterPartition(let streamID, let topicID, let partitionID, let targetNodes, let primaryNode):
            writer.write(UInt8(3))
            writer.write(streamID)
            writer.write(topicID)
            writer.write(partitionID)
            try writer.writeNodes(targetNodes, field: "targetNodes")
            try writer.writeNode(primaryNode, field: "primaryNode")
        case .evacuateClusterNode(let nodeID):
            writer.write(UInt8(8))
            try writer.writeNode(nodeID, field: "nodeID")
        case .redistributeClusterNodes(let nodeIDs):
            writer.write(UInt8(9))
            try writer.writeNodes(nodeIDs, field: "nodeIDs")
        case .replaceClusterNode(let nodeID, let spareNodeID):
            writer.write(UInt8(10))
            try writer.writeNode(nodeID, field: "nodeID")
            try writer.writeNode(spareNodeID, field: "spareNodeID")
        case .maintainClusterNode(let nodeID):
            writer.write(UInt8(11))
            try writer.writeNode(nodeID, field: "nodeID")
        case .promoteMetadataVoters(let nodes, let primaryNode):
            writer.write(UInt8(16))
            try writer.writeNodes(nodes, field: "nodes")
            try writer.writeNode(primaryNode, field: "primaryNode")
        case .removeMetadataVoter(let node, let primaryNode):
            writer.write(UInt8(17))
            try writer.writeNode(node, field: "node")
            try writer.writeNode(primaryNode, field: "primaryNode")
        case .activateRelease(let sourceLevel, let targetLevel):
            writer.write(UInt8(18))
            writer.write(sourceLevel)
            writer.write(targetLevel)
        }
        return writer.bytes
    }
}

private extension ByteWriter {
    mutating func writeNode(_ node: UInt8, field: String) throws {
        guard node < 32 else { throw IggyError(.invalidCommand, context: "\(field) must be in 0...31, got \(node)") }
        write(node)
    }

    mutating func writeNodes(_ nodes: [UInt8], field: String) throws {
        guard (1...32).contains(nodes.count) else { throw IggyError(.invalidCommand, context: "\(field) must contain 1 to 32 nodes") }
        write(UInt8(nodes.count))
        for node in nodes { try writeNode(node, field: field) }
    }
}
