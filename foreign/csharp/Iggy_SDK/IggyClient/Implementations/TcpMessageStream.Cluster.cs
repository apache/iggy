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

using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Mappers;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;

namespace Apache.Iggy.IggyClient.Implementations;

public sealed partial class TcpMessageStream
{
    /// <inheritdoc />
    public Task<ClusterMutation> AdmitClusterNodeAsync(AdmitClusterNode request, CancellationToken token = default) =>
        ManageClusterAsync(request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> CancelClusterOperationAsync(CancelClusterOperation request, CancellationToken token = default) =>
        ManageClusterAsync(request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> MoveClusterPartitionAsync(MoveClusterPartition request, CancellationToken token = default) =>
        ManageClusterAsync(request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> EvacuateClusterNodeAsync(EvacuateClusterNode request, CancellationToken token = default) =>
        ManageClusterAsync(request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> RedistributeClusterNodesAsync(RedistributeClusterNodes request, CancellationToken token = default) =>
        ManageClusterAsync(request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> ReplaceClusterNodeAsync(ReplaceClusterNode request, CancellationToken token = default) =>
        ManageClusterAsync(request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> MaintainClusterNodeAsync(MaintainClusterNode request, CancellationToken token = default) =>
        ManageClusterAsync(request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> PromoteMetadataVotersAsync(PromoteMetadataVoters request, CancellationToken token = default) =>
        ManageClusterAsync(request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> RemoveMetadataVoterAsync(RemoveMetadataVoter request, CancellationToken token = default) =>
        ManageClusterAsync(request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> ActivateReleaseAsync(ActivateRelease request, CancellationToken token = default) =>
        ManageClusterAsync(request, token);

    /// <inheritdoc />
    public async Task<ClusterMembers> GetClusterMembersPageAsync(PageQuery? query = null, CancellationToken token = default)
    {
        using var response = await SendWithResponseAsync(CommandCodes.GET_CLUSTER_MEMBERS_CODE,
            ClusterContracts.GetMembers(query ?? new PageQuery()), token);
        return ClusterMapper.Members(response.Memory.Span);
    }

    /// <inheritdoc />
    public async Task<ClusterOperation> GetClusterOperationAsync(ClusterOperationSelector selector,
        PageQuery? query = null, CancellationToken token = default)
    {
        var deadline = Environment.TickCount64 + VsrRequestTimeoutMs;
        var payload = ClusterContracts.GetOperation(selector, query ?? new PageQuery());
        var retries = 0;
        while (true)
        {
            ClusterOperation status;
            using (var response = await SendWithResponseAsync(CommandCodes.GET_CLUSTER_OPERATION_CODE,
                       payload, token, deadline: deadline))
            {
                if (response is not ClusterOperationReply operation)
                {
                    throw new InvalidResponseException("Missing cluster operation reply.");
                }
                status = ClusterMapper.Operation(operation.Memory.Span, operation.Protocol);
            }
            if (status.Kind != ClusterOperationKind.Maintenance || status.Observation.ObserverRole != ClusterObserverRole.Backup)
            {
                return status;
            }
            if (retries > 0)
            {
                var delay = PollRoutingRetryDelay(retries - 1, Random.Shared.NextDouble());
                if (Environment.TickCount64 + (long)delay.TotalMilliseconds >= deadline)
                {
                    throw PollNotAccepted();
                }
                await Task.Delay(delay, token);
            }
            retries++;
            await RefreshPartitionRosterAsync(deadline, token);
        }
    }

    private async Task<ClusterMutation> ManageClusterAsync(ClusterRequest request, CancellationToken token)
    {
        using var response = await SendWithResponseAsync(CommandCodes.MANAGE_CLUSTER_CODE,
            ClusterContracts.Manage(request), token);
        return ClusterMapper.Mutation(response.Memory.Span);
    }
}
