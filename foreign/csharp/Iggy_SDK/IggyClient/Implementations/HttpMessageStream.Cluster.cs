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

using System.Net.Http.Json;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Exceptions;

namespace Apache.Iggy.IggyClient.Implementations;

public partial class HttpMessageStream
{
    /// <inheritdoc />
    public Task<ClusterMutation> AdmitClusterNodeAsync(AdmitClusterNode request, CancellationToken token = default) =>
        ManageClusterAsync("/cluster/members", request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> CancelClusterOperationAsync(CancelClusterOperation request, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return ManageClusterAsync($"/cluster/operations/{request.OperationId}/cancel", request, token);
    }

    /// <inheritdoc />
    public Task<ClusterMutation> MoveClusterPartitionAsync(MoveClusterPartition request, CancellationToken token = default) =>
        ManageClusterAsync("/cluster/moves", request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> EvacuateClusterNodeAsync(EvacuateClusterNode request, CancellationToken token = default) =>
        ManageClusterAsync("/cluster/evacuations", request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> RedistributeClusterNodesAsync(RedistributeClusterNodes request, CancellationToken token = default) =>
        ManageClusterAsync("/cluster/redistributions", request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> ReplaceClusterNodeAsync(ReplaceClusterNode request, CancellationToken token = default) =>
        ManageClusterAsync("/cluster/replacements", request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> MaintainClusterNodeAsync(MaintainClusterNode request, CancellationToken token = default) =>
        ManageClusterAsync("/cluster/maintenance", request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> PromoteMetadataVotersAsync(PromoteMetadataVoters request, CancellationToken token = default) =>
        ManageClusterAsync("/cluster/metadata/voters", request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> RemoveMetadataVoterAsync(RemoveMetadataVoter request, CancellationToken token = default) =>
        ManageClusterAsync("/cluster/metadata/voters/remove", request, token);

    /// <inheritdoc />
    public Task<ClusterMutation> ActivateReleaseAsync(ActivateRelease request, CancellationToken token = default) =>
        ManageClusterAsync("/cluster/activations", request, token);

    /// <inheritdoc />
    public Task<ClusterMembers> GetClusterMembersPageAsync(PageQuery? query = null, CancellationToken token = default) =>
        ReadClusterAsync<ClusterMembers>("/cluster/members", query ?? new PageQuery(), token);

    /// <inheritdoc />
    public Task<ClusterOperation> GetClusterOperationAsync(ClusterOperationSelector selector,
        PageQuery? query = null, CancellationToken token = default)
    {
        var path = selector switch
        {
            ClusterOperationSelector.Operation operation => operation.Id.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ClusterOperationSelector.Request request => $"requests/{ClusterContracts.ValidateRequestId(request.Id):x32}",
            null => throw new ArgumentNullException(nameof(selector)),
            _ => "active"
        };
        return ReadClusterAsync<ClusterOperation>($"/cluster/operations/{path}", query ?? new PageQuery(), token);
    }

    private async Task<T> ReadClusterAsync<T>(string path, PageQuery query, CancellationToken token)
    {
        query.Validate();
        using var response = await _httpClient.GetAsync($"{path}?{query.ToHttpQuery()}&consistency=linearizable", token);
        return await ReadClusterResponseAsync<T>(response, token);
    }

    private async Task<ClusterMutation> ManageClusterAsync<T>(string path, T request, CancellationToken token)
        where T : ClusterRequest
    {
        ClusterContracts.Validate(request);
        using var response = await _httpClient.PostAsJsonAsync(path, request, _jsonSerializerOptions, token);
        return await ReadClusterResponseAsync<ClusterMutation>(response, token);
    }

    private async Task<T> ReadClusterResponseAsync<T>(HttpResponseMessage response, CancellationToken token)
    {
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response, shouldThrowOnGetNotFound: true);
        }
        return await response.Content.ReadFromJsonAsync<T>(_jsonSerializerOptions, token)
            ?? throw new InvalidResponseException("Missing cluster response.");
    }
}
