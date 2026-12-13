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

import Testing

@testable import Iggy

@Suite("Cluster scaling")
struct ClusterScalingTests {
    private let golden = GoldenFixture.shared
    private let id = UInt128Value(low: 0x0123_4567_89ab_cdef, high: 0xfedc_ba98_7654_3210)
    private let revision: UInt64 = 9_007_199_254_740_993

    @Test func negotiatedVersions() throws {
        #expect(ProtocolVersion.minimum.routeCommand == .getPartitionRoute)
        #expect(ProtocolVersion.placement.routeCommand == .getPartitionEpochRoute)
        #expect(ProtocolVersion(major: 0, minor: 12, patch: 6).negotiated == .current)
        let bind = try Requests.bindSession(
            clientID: 1, session: 100, metadataWatermark: 120, bindSecret: [UInt8](repeating: 0x5a, count: Requests.bindSecretSize),
            version: .current)
        #expect(bind == golden.bytes("request.bind_session_by_epoch"))
        let epoch = golden.bytes("response.partition_epoch_route")
        let route = try Responses.partitionRoute(epoch[...], byEpoch: true)
        #expect(route.configurationEpoch == .max)
        #expect(route.context.incarnation == 7)
        #expect(route.context.metadataOp == 10)
        #expect(route.view == 0)
        #expect(route.primaryReplica == 2)
        #expect(throws: IggyError.self) { try Responses.partitionRoute(epoch[...]) }
        #expect(throws: IggyError.self) { try Responses.partitionRoute(golden.bytes("response.partition_route")[...], byEpoch: true) }
    }

    @Test func generatedGrantRedactsItsBytes() throws {
        let secret = JoinGrant.generateSecret()
        #expect(String(describing: secret) == "JoinGrantSecret(<redacted>)")
        #expect(String(reflecting: secret) == "JoinGrantSecret(<redacted>)")
        #expect(Mirror(reflecting: secret).children.isEmpty)
        #expect(secret.exposeBytes().count == 32)
        #expect(secret.exposeHex().count == 64)
        #expect(secret.exposeHex() == secret.exposeBytes().map { ($0 < 16 ? "0" : "") + String($0, radix: 16) }.joined())
        let verifier = try JoinGrant.deriveJoinGrantVerifier(clusterID: id, secret: secret)
        #expect(try JoinGrant.deriveJoinGrantVerifier(clusterID: id, secret: secret.exposeBytes()) == verifier)
    }

    @Test func grantsAndActions() throws {
        let secret = Array(UInt8(0)..<32)
        for cluster in [UInt128Value(7), id] {
            #expect(try JoinGrant.deriveJoinGrantVerifier(clusterID: cluster, secret: secret) == golden.bytes("cluster.verifier.\(ClusterUID(cluster))"))
        }
        let verifier = try JoinGrant.deriveJoinGrantVerifier(clusterID: id, secret: secret)
        let endpoint = ClusterNodeEndpoint(name: "joiner-31", ip: "10.0.0.31", tcp: 8090, quic: 8080, http: 3000, websocket: 8092, replica: 8091)
        let actions: [(String, ClusterAction)] = [
            ("admit", .admitClusterNode(requestedSlot: 31, endpoint: endpoint, rack: "rack-z", grantVerifier: verifier, expiresAt: 1_700_000_060_000_000)),
            ("cancel", .cancelClusterOperation(operationID: 1 << 63)),
            ("move_partition", .moveClusterPartition(streamID: 3, topicID: 4, partitionID: 5, targetNodes: [31, 1, 2], primaryNode: 31)),
            ("evacuate", .evacuateClusterNode(nodeID: 2)),
            ("redistribute", .redistributeClusterNodes(nodeIDs: [3, 31])),
            ("replace", .replaceClusterNode(nodeID: 2, spareNodeID: 31)),
            ("maintain", .maintainClusterNode(nodeID: 1)),
            ("promote_voters", .promoteMetadataVoters(nodes: [31, 4], primaryNode: 31)),
            ("remove_voter", .removeMetadataVoter(node: 2, primaryNode: 0)),
            ("activate_release", .activateRelease(sourceLevel: 1, targetLevel: 2)),
        ]
        for (name, action) in actions {
            #expect(try Requests.manageCluster(requestID: id, expectedRevision: revision, action: action) == golden.bytes("cluster.mutations.\(name)"))
        }
        #expect(throws: IggyError.self) {
            try Requests.manageCluster(requestID: id, expectedRevision: revision, action: .maintainClusterNode(nodeID: 32))
        }
        #expect(throws: IggyError.self) {
            try Requests.manageCluster(requestID: .zero, expectedRevision: revision, action: .maintainClusterNode(nodeID: 1))
        }
        let receipt = try Responses.clusterMutation(golden.bytes("cluster.mutations.response")[...])
        #expect(receipt.operationID == .max)
        #expect(receipt.revision == 1 << 63)
        #expect(receipt.nodeID == 31)
        #expect(receipt.existing)
    }

    @Test func membershipAndSelectors() throws {
        let query = PageQuery()
        #expect(try Requests.listPage(query: query) == golden.bytes("cluster.members.request"))
        #expect(try Requests.clusterOperation(selector: .active, query: query) == golden.bytes("cluster.selectors.active"))
        #expect(try Requests.clusterOperation(selector: .request(id), query: query) == golden.bytes("cluster.selectors.request"))
        #expect(try Requests.clusterOperation(selector: .operation(revision), query: query) == golden.bytes("cluster.selectors.operation"))
        let body = golden.bytes("cluster.members.response")
        let members = try Responses.clusterMembers(body[...])
        #expect(members.clusterID == id)
        #expect(members.revision == revision)
        #expect(members.activeOperation == revision + 1)
        #expect(members.observation.configurationEpoch == 1 << 63)
        #expect(members.members.items.map(\.nodeID) == [0, 31])
        #expect(members.members.items.last?.observation.answerAge == nil)
        #expect(members.members.next?.description == "pg1_AR8AAAAAAAAA")
        #expect(throws: IggyError.self) { try Responses.clusterMembers(body.dropLast()) }
    }

    @Test func operationLayouts() throws {
        func status(_ name: String, _ version: ProtocolVersion) throws -> ClusterOperation {
            let bytes = golden.bytes("cluster.operations.\(name)_0_12_\(version.patch)")
            #expect(throws: IggyError.self) { try Responses.clusterOperation(bytes.dropLast(), version: version) }
            return try Responses.clusterOperation(bytes[...], version: version)
        }
        #expect(try status("admission", .minimum) == status("admission", .current))
        let removed = try status("evacuation_removed", .placement)
        #expect(try removed == status("evacuation_removed", .current))
        #expect(removed.placement?.stop == .removed(nodeID: 2, incarnation: id, decidedOp: (1 << 63) + 5))
        let maintenance = try status("maintenance_assessed", .placement)
        #expect(maintenance.placement?.stop == .assessed(nodeID: 1, safe: true, primaries: 0, revision: maintenance.revision))
        let metadata = try status("metadata_transition", .placement)
        #expect(metadata.metadata?.targetVoters == [0, 1, 2, 31])
        let activation = try status("activation_nonempty", .current)
        #expect(activation.activation?.blocker?.storageIncarnation == id)
        #expect(activation.groups.items.map(\.namespace) == [7, 42])
        #expect(activation.groups.items.first?.activation?.barrierOp == 101)
        #expect(activation.groups.items.last?.activation?.crossed == false)
        let bytes = golden.bytes("cluster.operations.activation_nonempty_0_12_5")
        #expect(throws: IggyError.self) { try Responses.clusterOperation(bytes[...], version: .placement) }
    }
}
