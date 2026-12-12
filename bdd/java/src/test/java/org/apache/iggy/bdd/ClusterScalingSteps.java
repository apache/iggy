/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iggy.bdd;

import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.cluster.ClusterMembers;
import org.apache.iggy.cluster.ClusterMutation;
import org.apache.iggy.cluster.ClusterOperation;
import org.apache.iggy.cluster.ClusterOperationSelector;
import org.apache.iggy.cluster.ClusterRequest;
import org.apache.iggy.cluster.ClusterRequestId;
import org.apache.iggy.system.PageQuery;

import java.math.BigInteger;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ClusterScalingSteps {
    private static final PageQuery FIRST = PageQuery.builder().build();
    private IggyTcpClient client;
    private List<ClusterMembers.Member> members;
    private BigInteger revision;
    private ClusterRequest.MaintainClusterNode request;
    private ClusterMutation mutation;

    @Given("I am authenticated on the cluster leader")
    public void login() {
        String[] address = TestEnvironment.leaderAddress().split(":", 2);
        client = IggyTcpClient.builder()
                .host(address[0])
                .port(Integer.parseInt(address[1]))
                .build();
        client.connect();
        client.users().login(TestEnvironment.rootUsername(), TestEnvironment.rootPassword());
    }

    @After("@cluster-scaling")
    public void close() {
        if (client != null) {
            client.close();
        }
    }

    @When("I read cluster members one at a time")
    public void readMembers() throws InterruptedException {
        var query = PageQuery.builder().limit(1).build();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            var first = client.system().getClusterMembersPage(query);
            var second = client.system()
                    .getClusterMembersPage(
                            query.withCursor(first.members().next().orElseThrow()));
            assertEquals(1, first.members().items().size());
            assertEquals(1, second.members().items().size());
            assertTrue(second.members().next().isEmpty());
            members = List.of(
                    first.members().items().get(0), second.members().items().get(0));
            if (first.revision().equals(second.revision())
                    && members.stream().noneMatch(member -> "0".repeat(32).equals(member.storageIncarnation()))) {
                revision = second.revision();
                return;
            }
            assertTrue(System.nanoTime() < deadline, "Both disks must be bound at one membership revision");
            Thread.sleep(100);
        }
    }

    @Then("I should see voters 0 and 1 in order with bound storage")
    public void checkMembers() {
        for (int id = 0; id < 2; id++) {
            var member = members.get(id);
            assertEquals(id, member.nodeId());
            assertEquals(ClusterMembers.Intent.VOTER, member.intent());
            assertEquals(ClusterMembers.CommittedRole.VOTER, member.committedRole());
            assertNotEquals("0".repeat(32), member.storageIncarnation());
        }
    }

    @When("I request maintenance for node 1 at the observed revision")
    public void requestMaintenance() {
        request = new ClusterRequest.MaintainClusterNode(ClusterRequestId.generate(), revision, 1);
        mutation = client.system().maintainClusterNode(request);
        assertFalse(mutation.existing());
    }

    @Then("replaying the request should return the same operation")
    public void replay() {
        var replay = client.system().maintainClusterNode(request);
        assertTrue(replay.existing());
        assertEquals(mutation.operationId(), replay.operationId());
        assertEquals(mutation.revision(), replay.revision());
    }

    @Then("the active operation should show maintenance on node 1")
    public void active() {
        var status = client.system().getClusterOperation(new ClusterOperationSelector.Active(), FIRST);
        assertEquals(mutation.operationId(), status.operationId());
        assertEquals(request.requestId(), status.requestId());
        assertEquals(1, status.nodeId());
        assertEquals(ClusterOperation.Kind.MAINTENANCE, status.kind());
        assertEquals(ClusterOperation.State.IN_PROGRESS, status.state());
        assertEquals(
                ClusterOperation.PlacementPhase.MAINTAINING,
                status.placement().orElseThrow().phase());
        assertTrue(status.placement().orElseThrow().cancellable());
    }

    @When("I cancel the maintenance operation")
    public void cancel() {
        var result = client.system()
                .cancelClusterOperation(new ClusterRequest.CancelClusterOperation(
                        ClusterRequestId.generate(), mutation.revision(), mutation.operationId()));
        assertEquals(mutation.operationId(), result.operationId());
    }

    @Then("the operation should be cancelled")
    public void cancelled() {
        var status = client.system()
                .getClusterOperation(new ClusterOperationSelector.Operation(mutation.operationId()), FIRST);
        assertEquals(ClusterOperation.State.CANCELLED, status.state());
        assertEquals(
                ClusterOperation.PlacementPhase.CANCELLED,
                status.placement().orElseThrow().phase());
        assertFalse(status.placement().orElseThrow().cancellable());
    }
}
