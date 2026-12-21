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

using System.Runtime.ExceptionServices;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Kinds;
using Apache.Iggy.Mappers;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging;

namespace Apache.Iggy.IggyClient.Implementations;

/// <summary>
///     Reads and sends in the rack of the client, as <c>core/sdk/src/driver/racks.rs</c> does: a fetch that stores
///     no offset and reads no stored one goes to an in-sync replica in the rack, and a balanced send prefers the
///     partitions whose primary is in the rack.
/// </summary>
public sealed partial class TcpMessageStream
{
    private readonly RackCache _racks = new();

    /// <summary>
    ///     The replica in the rack of the client that reads every target, unless a target reads from its primary or
    ///     has no cached route. A fetch that commits or starts at Next needs the primaries, which alone hold the
    ///     stored offsets.
    /// </summary>
    private async ValueTask<byte?> ReplicaForAsync(Identifier streamId, Identifier topicId,
        IReadOnlyList<(uint PartitionId, PollingStrategy Strategy)> targets, bool autoCommit, CancellationToken token)
    {
        if (_configuration.ClientRack is not { } rack || autoCommit
            || targets.Any(target => target.Strategy.Kind == MessagePolling.Next))
        {
            return null;
        }

        await RefreshRacksAsync(streamId, topicId, token);
        var partitions = targets.Select(target => target.PartitionId).ToArray();
        var nodes = new byte[partitions.Length];
        lock (_pollRoutingGate)
        {
            for (var index = 0; index < partitions.Length; index++)
            {
                if (!_partitionRoutes.TryGetValue(new PartitionRouteKey(streamId, topicId, partitions[index]),
                        out var route))
                {
                    return null;
                }
                nodes[index] = route.Route.PrimaryReplica;
            }
        }

        var primaries = (byte[])nodes.Clone();
        _racks.ReadNodes(rack, new TopicKey(streamId, topicId), partitions, nodes, Environment.TickCount64);
        if (nodes.Any(node => node != nodes[0]))
        {
            return null;
        }
        return nodes.Where((node, index) => node != primaries[index]).Any() ? nodes[0] : null;
    }

    /// <summary>
    ///     Sends a fetch once to <paramref name="replica" /> as a FetchMessagesFromReplica. A section that the replica
    ///     refuses pauses only its partition, and its route stays, because the primary did not move. Null when the
    ///     whole read failed, so the caller reads from the primary: the replica is paused then, unless the failure
    ///     was of the session, which the primary path waits to recover.
    /// </summary>
    private async Task<FetchedMessages?> FetchFromReplicaAsync(byte replica, TopicKey key, byte[] body,
        TimeSpan timeout, ulong generation, CancellationToken token)
    {
        await _deferredRequests.WaitAsync(token);
        try
        {
            var deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
            VsrAttempt attempt;
            try
            {
                if (await FindReadyReplicaAsync(replica, token) is not { } connection)
                {
                    PauseReplica(replica, null);
                    return null;
                }
                attempt = await connection.SendAttemptAsync(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE, body,
                    deadline, deadline, false, token, retryTransient: false,
                    context: new PartitionContext(0, 0, _metadataWatermark));
            }
            catch (Exception error) when (error is not (ObjectDisposedException or OperationCanceledException))
            {
                PauseReplica(replica, error);
                return null;
            }

            if (attempt.Error is { } failure)
            {
                if (failure is OperationCanceledException && token.IsCancellationRequested
                    || failure is NotConnectedException or ObjectDisposedException)
                {
                    ExceptionDispatchInfo.Throw(CallerError(failure));
                }
                if (IsSessionFailure(failure))
                {
                    ScheduleSessionRecovery(generation);
                    return null;
                }
                PauseReplica(replica, failure);
                return null;
            }

            FetchedMessages fetched;
            try
            {
                fetched = BinaryMapper.MapFetchedMessages(attempt.Response!, _configuration.MessageEncryptor);
            }
            catch (MalformedResponseException error)
            {
                attempt.Response!.Dispose();
                PauseReplica(replica, error);
                return null;
            }

            var refused = fetched.Sections.Where(section => section.Status != 0)
                .Select(section => section.PartitionId).ToArray();
            if (refused.Length > 0)
            {
                _racks.PausePartitions(key, refused, Environment.TickCount64);
            }
            return fetched;
        }
        finally
        {
            _deferredRequests.Release();
        }
    }

    /// <summary>The node that reads each partition, whose primaries are <paramref name="primaries" />.</summary>
    private async ValueTask<byte[]> ReadNodesAsync(Identifier streamId, Identifier topicId,
        IReadOnlyList<uint> partitions, byte[] primaries, CancellationToken token)
    {
        if (_configuration.ClientRack is not { } rack)
        {
            return primaries;
        }

        await RefreshRacksAsync(streamId, topicId, token);
        var readers = (byte[])primaries.Clone();
        _racks.ReadNodes(rack, new TopicKey(streamId, topicId), partitions, readers, Environment.TickCount64);
        return readers;
    }

    /// <summary>
    ///     The partitions of a topic of <paramref name="count" /> that a balanced send prefers: those whose primary,
    ///     as the client last saw it, is in the rack of the client, and those whose primary it has not seen yet.
    ///     Empty without a rack, or when no primary it saw is in the rack, so the sends spread over every partition.
    /// </summary>
    private async ValueTask<IReadOnlyList<uint>> BalancedPartitionsAsync(Identifier streamId, Identifier topicId,
        uint count, CancellationToken token)
    {
        if (_configuration.ClientRack is not { } rack)
        {
            return [];
        }

        await RefreshNodeRacksAsync(token);
        return _racks.BalancedPartitions(rack, new TopicKey(streamId, topicId), count, Environment.TickCount64,
            partition =>
            {
                lock (_pollRoutingGate)
                {
                    return _partitionRoutes.TryGetValue(new PartitionRouteKey(streamId, topicId, partition),
                        out var route)
                        ? route.Route.PrimaryReplica
                        : null;
                }
            });
    }

    /// <summary>
    ///     Looks the racks of the nodes and the in-sync replicas of the topic up again once their cache expired. A
    ///     failed lookup leaves them empty until the next expiry, so the reads meanwhile go to the primaries.
    /// </summary>
    private async ValueTask RefreshRacksAsync(Identifier streamId, Identifier topicId, CancellationToken token)
    {
        await RefreshNodeRacksAsync(token);
        var key = new TopicKey(streamId, topicId);
        if (!_racks.ClaimTopic(key, Environment.TickCount64))
        {
            return;
        }

        Dictionary<uint, IReadOnlyList<byte>> inSync = [];
        try
        {
            var partitions = await ReadWholeListAsync(CommandCodes.GET_PARTITIONS_CODE, [streamId, topicId],
                BinaryMapper.MapToPartition, token);
            foreach (var partition in partitions)
            {
                inSync[partition.Id] = partition.InSyncMembers;
            }
        }
        catch (Exception error) when (error is not OperationCanceledException || !token.IsCancellationRequested)
        {
            _logger.LogDebug(error, "Failed to read the in-sync replicas of topic {TopicId} in stream {StreamId}",
                topicId, streamId);
        }
        _racks.SetTopic(key, inSync);
    }

    private async ValueTask RefreshNodeRacksAsync(CancellationToken token)
    {
        if (!_racks.ClaimNodes(Environment.TickCount64))
        {
            return;
        }

        Dictionary<byte, string> nodes = [];
        try
        {
            using var reply = await SendWithResponseAsync(CommandCodes.GET_NODE_RACKS_CODE, Array.Empty<byte>(),
                token);
            nodes = BinaryMapper.MapNodeRacks(reply.Memory.Span);
        }
        catch (Exception error) when (error is not OperationCanceledException || !token.IsCancellationRequested)
        {
            _logger.LogDebug(error, "Failed to read the racks of the nodes");
        }
        _racks.SetNodes(nodes);
    }

    private void PauseReplica(byte replica, Exception? error)
    {
        _logger.LogDebug(error,
            "Replica {Replica} failed a read in the rack of the client, so the reads go to the primaries for a while",
            replica);
        _racks.PauseNode(replica, Environment.TickCount64);
    }
}
