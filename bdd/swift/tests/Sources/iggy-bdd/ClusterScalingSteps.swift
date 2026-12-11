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

enum ClusterScalingSteps {
    static func register(into registry: inout StepRegistry) {
        registry.step("I am authenticated on the cluster leader") { world, _ in
            let root = try Environment.rootCredentials()
            let client = try await world.connect(to: Environment.required("IGGY_TCP_ADDRESS_LEADER"))
            _ = try await client.login(username: root.username, password: root.password)
        }
        registry.step("I read cluster members one at a time") { world, _ in
            let client = try world.requireClient()
            let deadline = ContinuousClock.now + .seconds(30)
            repeat {
                let first = try await client.getClusterMembersPage(query: PageQuery(limit: 1))
                guard let next = first.members.next else { throw StepFailure("missing second page of voters") }
                let second = try await client.getClusterMembersPage(query: PageQuery(limit: 1, cursor: next))
                if first.revision == second.revision, first.members.items.first?.storageIncarnation.isZero == false,
                    second.members.items.first?.storageIncarnation.isZero == false
                {
                    world.clusterPages = [first, second]
                    return
                }
                try await Task.sleep(for: .milliseconds(100))
            } while ContinuousClock.now < deadline
            throw StepFailure("voters did not bind their disks at a common revision")
        }
        registry.step("I should see voters 0 and 1 in order with bound storage") { world, _ in
            let voters = world.clusterPages.flatMap { $0.members.items }
            try check(world.clusterPages.last?.members.next == nil, "unexpected page after node 1")
            try check(voters.map(\.nodeID) == [0, 1], "expected voters 0 and 1 in ascending order")
            try check(voters.allSatisfy { $0.committedRole == .voter && !$0.storageIncarnation.isZero }, "unbound voter")
        }
        registry.step("I request maintenance for node 1 at the observed revision") { world, _ in
            let receipt = try await maintain(world)
            try check(!receipt.existing, "the first request was a replay")
            world.maintenance = receipt
        }
        registry.step("replaying the request should return the same operation") { world, _ in
            let replay = try await maintain(world)
            let original = try receipt(world)
            try check(replay.existing && replay.operationID == original.operationID && replay.revision == original.revision, "unexpected replay receipt")
        }
        registry.step("the active operation should show maintenance on node 1") { world, _ in
            let operation = try await world.requireClient().getClusterOperation(selector: .active)
            let original = try receipt(world)
            try check(operation.operationID == original.operationID && operation.requestID == world.maintenanceRequest, "unexpected active operation")
            try check(operation.nodeID == 1 && operation.kind == .maintenance && operation.placement?.phase == .maintaining, "unexpected placement")
        }
        registry.step("I cancel the maintenance operation") { world, _ in
            let original = try receipt(world)
            let result = try await world.requireClient().cancelClusterAdmission(
                requestID: .random(), expectedRevision: original.revision, operationID: original.operationID)
            try check(result.operationID == original.operationID, "cancelled a different operation")
        }
        registry.step("the operation should be cancelled") { world, _ in
            let original = try receipt(world)
            let status = try await world.requireClient().getClusterOperation(selector: .operation(original.operationID))
            try check(status.state == .cancelled && status.placement?.cancellable == false, "maintenance is still active")
        }
    }

    private static func maintain(_ world: World) async throws -> ClusterMutation {
        guard let revision = world.clusterPages.last?.revision else { throw StepFailure("missing observed revision") }
        return try await world.requireClient().maintainClusterNode(requestID: world.maintenanceRequest, expectedRevision: revision, nodeID: 1)
    }

    private static func receipt(_ world: World) throws -> ClusterMutation {
        guard let receipt = world.maintenance else { throw StepFailure("missing maintenance receipt") }
        return receipt
    }
}
