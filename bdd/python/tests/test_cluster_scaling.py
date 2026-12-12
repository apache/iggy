# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import asyncio
import socket
from pathlib import Path

from apache_iggy import (
    ClusterCommittedRole,
    ClusterOperationKind,
    ClusterOperationSelector,
    ClusterOperationState,
    ClusterPlacementPhase,
    IggyClient,
    generate_cluster_request_id,
)
from pytest_bdd import given, scenarios, then, when

FEATURE_FILE = Path("/app/features/cluster_scaling.feature")
if not FEATURE_FILE.exists():
    FEATURE_FILE = (
        Path(__file__).resolve().parents[2] / "scenarios/cluster_scaling.feature"
    )
scenarios(str(FEATURE_FILE))


@given("I am authenticated on the cluster leader", target_fixture="cluster_client")
def authenticate(leader_address, root_credentials):
    host, port = leader_address.rsplit(":", 1)
    client = IggyClient(f"{socket.gethostbyname(host)}:{port}")

    async def login():
        await client.connect()
        await client.login_user(*root_credentials)

    async def shutdown():
        await client.shutdown()

    try:
        asyncio.run(login())
        yield client
    finally:
        asyncio.run(shutdown())


@when("I read cluster members one at a time", target_fixture="pages")
def read_members(cluster_client):
    async def read_pages():
        async with asyncio.timeout(15):
            while True:
                first = await cluster_client.get_cluster_members_page(limit=1)
                assert first.next is not None
                second = await cluster_client.get_cluster_members_page(
                    limit=1, cursor=first.next
                )
                assert second.next is None
                assert len(first.members) == len(second.members) == 1
                assert first.cluster_id == second.cluster_id
                if first.revision == second.revision and all(
                    int(member.storage_incarnation, 16)
                    for member in first.members + second.members
                ):
                    return first, second
                await asyncio.sleep(0.1)

    return asyncio.run(read_pages())


@then("I should see voters 0 and 1 in order with bound storage")
def check_voters(pages):
    for node_id, page in enumerate(pages):
        [member] = page.members
        assert member.node_id == node_id
        assert member.committed_role == ClusterCommittedRole.Voter
        assert len(member.storage_incarnation) == 32
        assert int(member.storage_incarnation, 16) != 0


@when(
    "I request maintenance for node 1 at the observed revision",
    target_fixture="maintenance",
)
def maintain(cluster_client, pages):
    request = (generate_cluster_request_id(), pages[0].revision, 1)

    async def start():
        return await cluster_client.maintain_cluster_node(*request)

    receipt = asyncio.run(start())
    assert not receipt.existing
    return request, receipt


@then("replaying the request should return the same operation")
def replay(cluster_client, maintenance):
    request, receipt = maintenance

    async def retry():
        return await cluster_client.maintain_cluster_node(*request)

    repeated = asyncio.run(retry())
    assert repeated.existing
    assert repeated.operation_id == receipt.operation_id
    assert repeated.revision == receipt.revision
    assert repeated.node_id == receipt.node_id == 1


@then("the active operation should show maintenance on node 1")
def active(cluster_client, maintenance):
    request, receipt = maintenance

    async def read():
        return await cluster_client.get_cluster_operation(
            ClusterOperationSelector.Active()
        )

    operation = asyncio.run(read())
    assert operation.operation_id == receipt.operation_id
    assert operation.request_id == request[0]
    assert operation.kind == ClusterOperationKind.Maintenance
    assert operation.state == ClusterOperationState.InProgress
    assert operation.node_id == 1
    assert operation.placement.subject_nodes == [1]
    assert operation.placement.phase == ClusterPlacementPhase.Maintaining


@when("I cancel the maintenance operation")
def cancel(cluster_client, maintenance):
    _, receipt = maintenance

    async def cancel_operation():
        return await cluster_client.cancel_cluster_operation(
            generate_cluster_request_id(), receipt.revision, receipt.operation_id
        )

    assert asyncio.run(cancel_operation()).operation_id == receipt.operation_id


@then("the operation should be cancelled")
def cancelled(cluster_client, maintenance):
    _, receipt = maintenance

    async def read():
        return await cluster_client.get_cluster_operation(
            ClusterOperationSelector.Operation(receipt.operation_id)
        )

    operation = asyncio.run(read())
    assert operation.operation_id == receipt.operation_id
    assert operation.state == ClusterOperationState.Cancelled
    assert operation.placement.phase == ClusterPlacementPhase.Cancelled
    assert not operation.placement.cancellable
