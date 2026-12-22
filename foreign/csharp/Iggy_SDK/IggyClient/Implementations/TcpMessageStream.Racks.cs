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
    ///     stored offsets. The rack lookups share the fetch deadline, so a slow lookup never outlasts the fetch.
    /// </summary>
    private async ValueTask<byte?> ReplicaForAsync(Identifier streamId, Identifier topicId,
        IReadOnlyList<(uint PartitionId, PollingStrategy Strategy)> targets, bool autoCommit, long deadline,
        CancellationToken token)
    {
        if (_configuration.ClientRack is not { } rack || autoCommit
            || targets.Any(target => target.Strategy.Kind == MessagePolling.Next))
        {
            return null;
        }

        await RefreshRacksAsync(streamId, topicId, deadline, token);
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
    ///     Takes the deferred slot that the replica attempt of a fetch and its fallback to the primary share, so the
    ///     fallback never waits behind other fetches for a second one. A wait past <paramref name="deadline" /> fails
    ///     the fetch as the primary path fails it.
    /// </summary>
    private async Task AdmitDeferredAsync(long deadline, ulong generation, CancellationToken token)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(token, _clientLifetime.Token);
        cancellation.CancelAfter((int)Math.Clamp(deadline - Environment.TickCount64, 0, int.MaxValue));
        try
        {
            await _deferredRequests.WaitAsync(cancellation.Token);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            throw _consensusSession.Ended(generation) ?? PollNotAccepted();
        }
    }

    /// <summary>
    ///     Sends a fetch once to <paramref name="replica" /> as a FetchMessagesFromReplica, in the deferred slot the
    ///     caller holds. A section that the replica refuses pauses only its partition, and its route stays, because
    ///     the primary did not move. Null when the whole read failed, so the caller reads from the primary, and
    ///     <see cref="PausesReplica" /> decides whether the replica is paused. A stopped or disconnected client and a
    ///     canceled read end the fetch instead.
    /// </summary>
    private async Task<FetchedMessages?> FetchFromReplicaAsync(byte replica, TopicKey key, byte[] body,
        long deadline, ulong generation, CancellationToken token)
    {
        VsrConnection? connection;
        lock (_pollRoutingGate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            connection = _replicaLinks.TryGetValue(replica, out var slot) ? slot.Connection : null;
        }
        // The primary serves the read at once, so a replica whose link is not up is not awaited.
        if (connection is not { IsReady: true })
        {
            PauseReplica(replica, null);
            return null;
        }

        var startedUnder = _consensusSession.Generation;
        var attempt = await connection.SendAttemptAsync(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE, body,
            deadline, deadline, false, token, retryTransient: false,
            context: new PartitionContext(0, 0, _metadataWatermark));
        if (attempt.Error is { } failure)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            token.ThrowIfCancellationRequested();
            if (State == ConnectionState.Disconnected)
            {
                throw _consensusSession.Ended(generation) ?? new NotConnectedException();
            }
            if (IsSessionFailure(failure))
            {
                ScheduleSessionRecovery(startedUnder);
            }
            if (PausesReplica(failure, startedUnder != _consensusSession.Generation,
                    Environment.TickCount64 >= deadline))
            {
                PauseReplica(replica, failure);
            }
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

    /// <summary>
    ///     Whether a replica that failed the whole read of a fetch reads from the primaries for a while. A refusal of
    ///     the session, also one that only detached the link of the replica from a session that stays bound, says
    ///     nothing of the replica, and neither does a failure that came back past the deadline of the fetch or under
    ///     another session. The primary path meets those again, and recovers the session or fails as any read does.
    /// </summary>
    internal static bool PausesReplica(Exception failure, bool sessionChanged, bool deadlinePassed) =>
        !sessionChanged && !deadlinePassed && !IsSessionFailure(failure, binding: true)
        && failure is not (IggyInvalidStatusCodeException { FromServer: true, StatusCode: VsrError.STALE_CLIENT }
            or IggyInvalidStatusCodeException
        {
            InnerException: IggyInvalidStatusCodeException { StatusCode: VsrError.UNAUTHENTICATED }
        });

    /// <summary>The node that reads each partition, whose primaries are <paramref name="primaries" />.</summary>
    private async ValueTask<byte[]> ReadNodesAsync(Identifier streamId, Identifier topicId,
        IReadOnlyList<uint> partitions, byte[] primaries, long deadline, CancellationToken token)
    {
        if (_configuration.ClientRack is not { } rack)
        {
            return primaries;
        }

        await RefreshRacksAsync(streamId, topicId, deadline, token);
        var readers = (byte[])primaries.Clone();
        _racks.ReadNodes(rack, new TopicKey(streamId, topicId), partitions, readers, Environment.TickCount64);
        return readers;
    }

    /// <summary>
    ///     The partitions of a topic of <paramref name="count" /> that a balanced send to <paramref name="rack" />
    ///     prefers: those whose primary, as the client last saw it, is in the rack of the client, and those whose
    ///     primary it has not seen yet. Empty when no primary it saw is in the rack, so the sends spread over every
    ///     partition. The caller skips the call for a client without a rack.
    /// </summary>
    private async ValueTask<IReadOnlyList<uint>> BalancedPartitionsAsync(string rack, Identifier streamId,
        Identifier topicId, uint count, long deadline, CancellationToken token)
    {
        await RefreshNodeRacksAsync(deadline, token);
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
    private async ValueTask RefreshRacksAsync(Identifier streamId, Identifier topicId, long deadline,
        CancellationToken token)
    {
        await RefreshNodeRacksAsync(deadline, token);
        var key = new TopicKey(streamId, topicId);
        if (!_racks.ClaimTopic(key, Environment.TickCount64))
        {
            return;
        }

        Dictionary<uint, IReadOnlyList<byte>> inSync = [];
        try
        {
            var partitions = await ReadWholeListAsync(CommandCodes.GET_PARTITIONS_CODE, [streamId, topicId],
                BinaryMapper.MapToPartition, token, deadline);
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

    private async ValueTask RefreshNodeRacksAsync(long deadline, CancellationToken token)
    {
        if (!_racks.ClaimNodes(Environment.TickCount64))
        {
            return;
        }

        Dictionary<byte, string> nodes = [];
        try
        {
            using var reply = await SendWithResponseAsync(CommandCodes.GET_NODE_RACKS_CODE, Array.Empty<byte>(),
                token, deadline: deadline);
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
