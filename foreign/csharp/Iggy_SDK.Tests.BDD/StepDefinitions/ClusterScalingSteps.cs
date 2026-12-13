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

using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Factory;
using Reqnroll;
using Shouldly;
using TestContext = Apache.Iggy.Tests.BDD.Context.TestContext;
using TestEnvironment = Apache.Iggy.Tests.BDD.Context.TestEnvironment;

namespace Apache.Iggy.Tests.BDD.StepDefinitions;

[Binding]
public class ClusterScalingSteps(TestContext context)
{
    private ClusterMembers _first = null!;
    private ClusterMembers _second = null!;
    private MaintainClusterNode _maintenance = null!;
    private ClusterMutation _receipt = null!;

    [Given("I am authenticated on the cluster leader")]
    public async Task Login()
    {
        context.IggyClient = IggyClientFactory.CreateClient(new IggyClientConfigurator
        {
            BaseAddress = context.LeaderTcpUrl,
            Protocol = Protocol.Tcp
        });
        await context.IggyClient.ConnectAsync();
        (await context.IggyClient.LoginUserAsync(TestEnvironment.RootUsername, TestEnvironment.RootPassword))
            .ShouldNotBeNull();
    }

    [When("I read cluster members one at a time")]
    public async Task Members()
    {
        var query = new PageQuery { Limit = 1 };
        using var readiness = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        do
        {
            _first = await context.IggyClient.GetClusterMembersPageAsync(query, readiness.Token);
            _first.Members.Next.ShouldNotBeNull();
            _second = await context.IggyClient.GetClusterMembersPageAsync(query with { Cursor = _first.Members.Next },
                readiness.Token);
            if (_first.Revision == _second.Revision && _first.Members.Items.Single().StorageIncarnation != 0
                && _second.Members.Items.Single().StorageIncarnation != 0)
            {
                return;
            }
            await Task.Delay(100, readiness.Token);
        } while (true);
    }

    [Then("I should see voters 0 and 1 in order with bound storage")]
    public void Voters()
    {
        _second.Members.Next.ShouldBeNull();
        _second.ClusterId.ShouldBe(_first.ClusterId);
        _second.Revision.ShouldBe(_first.Revision);
        var members = new[] { _first.Members.Items.Single(), _second.Members.Items.Single() };
        for (byte node = 0; node < members.Length; node++)
        {
            members[node].NodeId.ShouldBe(node);
            members[node].CommittedRole.ShouldBe(ClusterCommittedRole.Voter);
            members[node].StorageIncarnation.ShouldNotBe(UInt128.Zero);
        }
    }

    [When("I request maintenance for node 1 at the observed revision")]
    public async Task Maintain()
    {
        _maintenance = new MaintainClusterNode(ClusterRequest.NewRequestId(), _second.Revision, 1);
        _receipt = await context.IggyClient.MaintainClusterNodeAsync(_maintenance);
        _receipt.Existing.ShouldBeFalse();
    }

    [Then("replaying the request should return the same operation")]
    public async Task Replay()
    {
        var replay = await context.IggyClient.MaintainClusterNodeAsync(_maintenance);
        replay.ShouldBe(_receipt with { Existing = true });
    }

    [Then("the active operation should show maintenance on node 1")]
    public async Task Active()
    {
        var active = await context.IggyClient.GetClusterOperationAsync(ClusterOperationSelector.Active);
        active.OperationId.ShouldBe(_receipt.OperationId);
        active.RequestId.ShouldBe(_maintenance.RequestId);
        active.Kind.ShouldBe(ClusterOperationKind.Maintenance);
        active.NodeId.ShouldBe((byte)1);
        active.Placement.ShouldNotBeNull().Phase.ShouldBe(ClusterPlacementPhase.Maintaining);
    }

    [When("I cancel the maintenance operation")]
    public async Task Cancel()
    {
        var result = await context.IggyClient.CancelClusterOperationAsync(
            new CancelClusterOperation(ClusterRequest.NewRequestId(), _receipt.Revision, _receipt.OperationId));
        result.OperationId.ShouldBe(_receipt.OperationId);
    }

    [Then("the operation should be cancelled")]
    public async Task Cancelled()
    {
        var operation = await context.IggyClient.GetClusterOperationAsync(
            new ClusterOperationSelector.Operation(_receipt.OperationId));
        operation.State.ShouldBe(ClusterOperationState.Cancelled);
        operation.Placement.ShouldNotBeNull().Cancellable.ShouldBeFalse();
    }
}
