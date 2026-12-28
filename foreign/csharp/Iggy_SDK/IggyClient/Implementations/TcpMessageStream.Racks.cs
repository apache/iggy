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
///     Reads and sends in the rack of the client, as <c>core/sdk/src/driver/racks.rs</c> does: a fetch of a consumer
///     that stores no offset and reads no stored one goes to an in-sync replica in the rack, and a balanced send
///     prefers the partitions whose primary is in the rack.
/// </summary>
public sealed partial class TcpMessageStream
{
    private const long ReplyMarginMs = (long)(DeferredPollOptions.REPLY_MARGIN_US / 1_000);

    private readonly RackCache _racks = new();

    /// <summary>
    ///     The replica in the rack of the client that reads every target, unless a target reads from its primary or
    ///     has no cached route. A consumer group, and a fetch that commits or starts at Next, need the primaries,
    ///     which alone hold the stored offsets and the group state, so their replica refuses them. The rack lookups
    ///     take at most <see cref="RackCache.RACKS_REFRESH_BUDGET_MS" /> of the fetch deadline.
    /// </summary>
    private async ValueTask<byte?> ReplicaForAsync(Identifier streamId, Identifier topicId,
        IReadOnlyList<(uint PartitionId, PollingStrategy Strategy)> targets, Consumer consumer, bool autoCommit,
        long deadline, CancellationToken token)
    {
        if (_configuration.ClientRack is not { } rack || consumer.Type != ConsumerType.Consumer || autoCommit
            || targets.Any(target => target.Strategy.Kind == MessagePolling.Next))
        {
            return null;
        }

        await RefreshRacksAsync(rack, streamId, topicId, deadline, token);
        var partitions = targets.Select(target => target.PartitionId).ToArray();
        var primaries = new byte[partitions.Length];
        lock (_pollRoutingGate)
        {
            for (var index = 0; index < partitions.Length; index++)
            {
                if (!_partitionRoutes.TryGetValue(new PartitionRouteKey(streamId, topicId, partitions[index]),
                        out var route))
                {
                    return null;
                }
                primaries[index] = route.Route.PrimaryReplica;
            }
        }

        return _racks.SharedReadNode(rack, new TopicKey(streamId, topicId), partitions, primaries,
            Environment.TickCount64);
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
    ///     <see cref="PausesReplica" /> decides whether the replica is paused. A refusal of the topic or of the user
    ///     pauses only the partitions of <paramref name="targets" /> instead. A stopped or disconnected client and a
    ///     canceled read end the fetch instead, as does a sign-in or sign-out by the caller since
    ///     <paramref name="generation" />. A session recovery and a lost connection drop every link, which says
    ///     nothing of the replica, so the primary path meets them and the replica is not paused.
    /// </summary>
    private async Task<FetchedMessages?> FetchFromReplicaAsync(byte replica, TopicKey key,
        IReadOnlyList<(uint PartitionId, PollingStrategy Strategy)> targets, byte[] body, long deadline,
        ulong generation, CancellationToken token)
    {
        VsrConnection? connection;
        lock (_pollRoutingGate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            connection = _replicaLinks.TryGetValue(replica, out var slot) ? slot.Connection : null;
        }
        // Resolved before the session is checked, so a sign-in after the check never carries this read.
        var frame = _consensusSession.Resolve(VsrOperations.ForCode(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        if (_consensusSession.Ended(generation) is { } ended)
        {
            throw ended;
        }
        if (State == ConnectionState.Disconnected || !_consensusSession.IsBound
            || generation != _consensusSession.Generation)
        {
            return null;
        }
        // The primary serves the read at once, so a replica whose link is not up is not awaited.
        if (connection is not { IsReady: true })
        {
            PauseReplica(replica, null);
            return null;
        }

        var started = Environment.TickCount64;
        var attempt = await connection.SendAttemptAsync(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE, body,
            deadline, deadline, false, token, retryTransient: false,
            context: new PartitionContext(0, 0, _metadataWatermark), retainedFrame: frame);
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
                ScheduleSessionRecovery(generation);
            }
            if (!PausesReplica(failure, generation != _consensusSession.Generation,
                    started >= deadline - ReplyMarginMs))
            {
                return null;
            }
            if (RefusesTopic(failure))
            {
                _logger.LogDebug(failure,
                    "Replica {Replica} refused a read of its topic in the rack of the client, so its partitions read from their primaries for a while",
                    replica);
                _racks.PausePartitions(key, targets.Select(target => target.PartitionId), Environment.TickCount64);
            }
            else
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
        if (_consensusSession.Ended(generation) is { } replyEnded)
        {
            fetched.Dispose();
            throw replyEnded;
        }
        return fetched;
    }

    /// <summary>
    ///     Whether a replica that failed the whole read of a fetch reads from the primaries for a while. A refusal of
    ///     the session, also one that only detached the link of the replica from a session that stays bound, says
    ///     nothing of the replica, and neither does a failure under another session or of a read that started with
    ///     less than the reply margin left, which a healthy replica could not answer in time. A read that started
    ///     earlier and got no reply does pause it, so a silent replica stops taking reads. The primary path meets the
    ///     others again, and recovers the session or fails as any read does.
    /// </summary>
    internal static bool PausesReplica(Exception failure, bool sessionChanged, bool startedLate) =>
        !sessionChanged && !startedLate && !IsSessionFailure(failure, binding: true)
        && failure is not (IggyInvalidStatusCodeException { FromServer: true, StatusCode: VsrError.STALE_CLIENT }
            or IggyInvalidStatusCodeException
        {
            InnerException: IggyInvalidStatusCodeException { StatusCode: VsrError.UNAUTHENTICATED }
        });

    /// <summary>
    ///     Whether a replica refused a read for its topic or its user, not for its own health. The primary answers it
    ///     the same way, so only the partitions of the read pause.
    /// </summary>
    private static bool RefusesTopic(Exception failure) => failure is IggyInvalidStatusCodeException
    {
        FromServer: true,
        StatusCode: VsrError.UNAUTHORIZED or VsrError.STREAM_ID_NOT_FOUND or VsrError.STREAM_NAME_NOT_FOUND
        or VsrError.TOPIC_ID_NOT_FOUND or VsrError.TOPIC_NAME_NOT_FOUND
    };

    /// <summary>The node that reads each partition, whose primaries are <paramref name="primaries" />.</summary>
    private async ValueTask<byte[]> ReadNodesAsync(Identifier streamId, Identifier topicId,
        IReadOnlyList<uint> partitions, byte[] primaries, long deadline, CancellationToken token)
    {
        if (_configuration.ClientRack is not { } rack)
        {
            return primaries;
        }

        await RefreshRacksAsync(rack, streamId, topicId, deadline, token);
        var readers = (byte[])primaries.Clone();
        _racks.ReadNodes(rack, new TopicKey(streamId, topicId), partitions, readers, Environment.TickCount64);
        return readers;
    }

    /// <summary>
    ///     The partitions of a topic of <paramref name="count" /> that a balanced send to <paramref name="rack" />
    ///     prefers: those whose primary, as the client last saw it, is in the rack of the client, and those whose
    ///     primary it has not seen yet. Empty when no primary it saw is in the rack, so the sends spread over every
    ///     partition. A route that a fetch or a send would look up again, such as one that a refusal as not primary
    ///     marked stale or one of an earlier session, counts as unseen, so a send learns where its primary went. The
    ///     caller skips the call for a client without a rack.
    /// </summary>
    private async ValueTask<IReadOnlyList<uint>> BalancedPartitionsAsync(string rack, Identifier streamId,
        Identifier topicId, uint count, long deadline, CancellationToken token)
    {
        await RefreshNodeRacksAsync(RefreshBudget(deadline), token);
        return _racks.BalancedPartitions(rack, new TopicKey(streamId, topicId), count, Environment.TickCount64,
            partition =>
            {
                lock (_pollRoutingGate)
                {
                    return _partitionRoutes.TryGetValue(new PartitionRouteKey(streamId, topicId, partition),
                        out var route) && IsUsable(route)
                        ? (route.Route.PrimaryReplica, Volatile.Read(ref route.ConfirmedAt))
                        : null;
                }
            });
    }

    /// <summary>
    ///     Looks the racks of the nodes and the in-sync replicas of the topic up again once their cache expired. A
    ///     failed lookup keeps the last ones and is retried after <see cref="RackCache.RACKS_RETRY_MS" />, and both
    ///     lookups together wait at most <see cref="RackCache.RACKS_REFRESH_BUDGET_MS" />, so a silent metadata
    ///     primary delays the caller by that much and the caller reads with the last known racks. Without a node in
    ///     <paramref name="rack" />, every read goes to a primary, so the in-sync replicas are not listed.
    /// </summary>
    private async ValueTask RefreshRacksAsync(string rack, Identifier streamId, Identifier topicId, long deadline,
        CancellationToken token)
    {
        var budget = RefreshBudget(deadline);
        await RefreshNodeRacksAsync(budget, token);
        var key = new TopicKey(streamId, topicId);
        if (!_racks.HasRack(rack) || !_racks.ClaimTopic(key, Environment.TickCount64))
        {
            return;
        }

        Dictionary<uint, IReadOnlyList<byte>> inSync = [];
        try
        {
            var partitions = await ReadWholeListAsync(CommandCodes.GET_PARTITIONS_CODE, [streamId, topicId],
                BinaryMapper.MapToPartition, token, budget);
            foreach (var partition in partitions)
            {
                inSync[partition.Id] = partition.InSyncMembers;
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            _racks.ReleaseTopic(key);
            throw;
        }
        catch (IggyInvalidStatusCodeException error) when (error.StatusCode == VsrError.UNAUTHORIZED)
        {
            // A missing permission is not transient, so it keeps the whole interval instead of a retry each second.
            _logger.LogWarning(error,
                "A client with a rack cannot list the in-sync replicas of topic {TopicId} in stream {StreamId}: ClientRack needs the ReadTopic permission, so the reads go to the primaries",
                topicId, streamId);
            return;
        }
        catch (Exception error)
        {
            _logger.LogDebug(error,
                "Failed to read the in-sync replicas of topic {TopicId} in stream {StreamId}, so the last ones stay",
                topicId, streamId);
            _racks.RetryTopic(key, Environment.TickCount64);
            return;
        }
        _racks.SetTopic(key, inSync);
    }

    private async ValueTask RefreshNodeRacksAsync(long budget, CancellationToken token)
    {
        if (!_racks.ClaimNodes(Environment.TickCount64))
        {
            return;
        }

        Dictionary<byte, string> nodes;
        try
        {
            using var reply = await SendWithResponseAsync(CommandCodes.GET_NODE_RACKS_CODE, Array.Empty<byte>(),
                token, deadline: budget);
            nodes = BinaryMapper.MapNodeRacks(reply.Memory.Span);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            _racks.ReleaseNodes();
            throw;
        }
        catch (Exception error)
        {
            _logger.LogDebug(error, "Failed to read the racks of the nodes, so the last ones stay");
            _racks.RetryNodes(Environment.TickCount64);
            return;
        }
        _racks.SetNodes(nodes);
    }

    /// <summary>When the rack lookups of a call with <paramref name="deadline" /> give up.</summary>
    private static long RefreshBudget(long deadline) =>
        Math.Min(deadline, Environment.TickCount64 + RackCache.RACKS_REFRESH_BUDGET_MS);

    private void PauseReplica(byte replica, Exception? error)
    {
        _logger.LogDebug(error,
            "Replica {Replica} failed a read in the rack of the client, so the reads go to the primaries for a while",
            replica);
        _racks.PauseNode(replica, Environment.TickCount64);
    }
}
