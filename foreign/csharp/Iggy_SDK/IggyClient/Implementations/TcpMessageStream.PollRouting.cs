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

using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Net.Sockets;
using System.Runtime.ExceptionServices;
using System.Text;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Enums;
using Apache.Iggy.Extensions;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Kinds;
using Apache.Iggy.Mappers;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;

namespace Apache.Iggy.IggyClient.Implementations;

public sealed partial class TcpMessageStream
{
    private const int MaxCachedPartitionRoutes = 4096;
    private const int PollRoutingRetryIntervalMs = 50;
    private const int PollRoutingRetryMaxIntervalMs = 1_000;
    private const int ConsumerSessionSize = 32;
    private const int ConsumerSessionEpochOffset = 16;
    private const int ConsumerSessionWatermarkOffset = 24;
    private const int IdentifierPrefixSize = 2;
    private const byte ConsumerGroupWireKind = 2;
    private const byte StringKind = 2;

    private const int MaxRouteLookupsInFlight = 16;

    private readonly SemaphoreSlim _deferredRequests =
        new(DeferredPollOptions.MAX_PARKED_REQUESTS, DeferredPollOptions.MAX_PARKED_REQUESTS);
    private readonly object _pollRoutingGate = new();
    private readonly Dictionary<PartitionRouteKey, CachedRoute> _partitionRoutes = [];
    private readonly Dictionary<byte, string> _replicaEndpoints = [];
    private ulong _metadataWatermark;
    private int _clusterNodeCount;
    private uint? _rememberedUserId;
    private AutoLoginSettings? _configuredLoginOverride;

    /// <summary>
    ///     When set, turns the drawn pause after a refusal that a call retries into the pause that the call takes, so a
    ///     test can end a call at its deadline between two attempts.
    /// </summary>
    internal Func<TimeSpan, TimeSpan>? RefusalPauseHook { get; set; }

    private readonly record struct PartitionRouteKey(Identifier StreamId, Identifier TopicId, uint PartitionId);
    private sealed record CachedRoute(ulong Generation, PartitionRoute Route,
        PartitionRoute Floor, bool Stale, long Sequence, long RefusedAt = 0)
    {
        /// <summary>
        ///     When the route was looked up, or when its primary last answered a request of its partition. A balanced
        ///     send of a client with a rack takes an older primary as unknown. Moves forward without the lock.
        /// </summary>
        internal long ConfirmedAt;

        internal bool Accepts(PartitionRoute candidate, bool direct, long lookup)
        {
            if (candidate.MetadataOp < Floor.MetadataOp || candidate.Version.CompareTo(Floor.Version) < 0)
            {
                return false;
            }
            if (candidate.Version != Floor.Version)
            {
                return true;
            }
            return lookup >= RefusedAt && candidate.PrimaryReplica == Floor.PrimaryReplica
                && (RefusedAt == 0 || direct && candidate.ConfigurationEpoch > 0);
        }
    }
    private long _routeSequence;
    private readonly record struct SendTarget(PartitionRouteKey Key, byte[]? Query);

    /// <summary>
    ///     Where the wait and the request timeout of a deferred request sit in its body, and the values the caller
    ///     encoded there. Every attempt sends what is left of both: a non-replicated read has no replay receipt,
    ///     so its budget shrinks without a new request identity. A fetch keeps the reply margin also without a wait.
    /// </summary>
    private readonly record struct DeferredBudget(int WaitOffset, int TimeoutOffset, ulong WaitUs, ulong TimeoutUs,
        bool KeepsMargin)
    {
        internal static DeferredBudget? Read(int code, ReadOnlySpan<byte> body)
        {
            int waitOffset;
            int timeoutOffset;
            if (code == CommandCodes.POLL_MESSAGES_DEFERRED_CODE)
            {
                waitOffset = body.Length - TcpContracts.DEFERRED_POLL_TAIL_SIZE;
                timeoutOffset = body.Length - sizeof(ulong);
            }
            else if (code == CommandCodes.FETCH_MESSAGES_CODE)
            {
                waitOffset = 1;
                _ = ReadIdentifier(body, ref waitOffset);
                _ = ReadIdentifier(body, ref waitOffset);
                _ = ReadIdentifier(body, ref waitOffset);
                timeoutOffset = waitOffset + sizeof(ulong);
            }
            else
            {
                return null;
            }

            if (waitOffset < 0 || timeoutOffset + sizeof(ulong) > body.Length)
            {
                throw VsrError.Exception(VsrError.INVALID_COMMAND, "The deferred request body is truncated.");
            }

            return new DeferredBudget(waitOffset, timeoutOffset,
                BinaryPrimitives.ReadUInt64LittleEndian(body[waitOffset..]),
                BinaryPrimitives.ReadUInt64LittleEndian(body[timeoutOffset..]),
                code == CommandCodes.FETCH_MESSAGES_CODE);
        }

        /// <summary>
        ///     Writes into <paramref name="body" /> what is left after <paramref name="spent" />, measured with a
        ///     stopwatch as for <see cref="DeferredPollOptions.Remaining" />. The timeout also ends within
        ///     <paramref name="budget" />, the time this client gives the call. The wait keeps its reply margin, so an
        ///     idle wait still answers before the client gives up.
        /// </summary>
        /// <exception cref="IggyInvalidStatusCodeException">Status 58 once nothing is left to send.</exception>
        internal void Spend(Span<byte> body, TimeSpan budget, TimeSpan spent)
        {
            var spentUs = DeferredPollOptions.Micros(spent);
            var timeoutUs = Math.Min(TimeoutUs > spentUs ? TimeoutUs - spentUs : 0,
                DeferredPollOptions.Micros(budget - spent));
            if (timeoutUs == 0 || KeepsMargin && timeoutUs < DeferredPollOptions.REPLY_MARGIN_US)
            {
                throw PollNotAccepted();
            }

            var waitUs = Math.Min(WaitUs > spentUs ? WaitUs - spentUs : 0,
                timeoutUs > DeferredPollOptions.REPLY_MARGIN_US ? timeoutUs - DeferredPollOptions.REPLY_MARGIN_US : 0);
            BinaryPrimitives.WriteUInt64LittleEndian(body[WaitOffset..], waitUs);
            BinaryPrimitives.WriteUInt64LittleEndian(body[TimeoutOffset..], timeoutUs);
        }
    }

    internal bool RetainsOperation(ulong operationId)
    {
        try
        {
            _mutations.Retained(operationId);
            return true;
        }
        catch (VsrOperationNotRetainedException)
        {
            return false;
        }
    }

    private static SendTarget ParseSendTarget(ReadOnlySpan<byte> body, out int partitionOffset)
    {
        var position = sizeof(uint);
        var streamId = ReadIdentifier(body, ref position);
        var topicId = ReadIdentifier(body, ref position);
        if (position + IdentifierPrefixSize > body.Length)
        {
            throw TruncatedSend();
        }

        if (body[position] != (byte)Apache.Iggy.Enums.Partitioning.PartitionId)
        {
            throw VsrError.Exception(VsrError.FEATURE_UNAVAILABLE,
                "A raw SendMessages request has to name an explicit partition id, so the client can capture the " +
                "partition context. Use SendMessagesAsync, which resolves balanced and message-key partitioning, " +
                "or send to an explicit partition id.");
        }

        if (body[position + 1] != sizeof(uint) || position + IdentifierPrefixSize + sizeof(uint) > body.Length)
        {
            throw TruncatedSend();
        }

        partitionOffset = position + IdentifierPrefixSize;
        var partitionId = BinaryPrimitives.ReadUInt32LittleEndian(body[partitionOffset..]);
        var query = new byte[position];
        body[sizeof(uint)..position].CopyTo(query);
        BinaryPrimitives.WriteUInt32LittleEndian(query.AsSpan(position - sizeof(uint)), partitionId);
        return new SendTarget(new PartitionRouteKey(streamId, topicId, partitionId), query);
    }

    private static Identifier ReadIdentifier(ReadOnlySpan<byte> body, ref int position)
    {
        if (position + IdentifierPrefixSize > body.Length
            || position + IdentifierPrefixSize + body[position + 1] > body.Length)
        {
            throw TruncatedSend();
        }

        var identifier = new Identifier
        {
            Kind = body[position] switch
            {
                1 => IdKind.Numeric,
                2 => IdKind.String,
                _ => throw VsrError.Exception(VsrError.INVALID_COMMAND, "Invalid identifier kind.")
            },
            Value = body.Slice(position + IdentifierPrefixSize, body[position + 1]).ToArray()
        };
        position += IdentifierPrefixSize + body[position + 1];
        return identifier;
    }

    private static IggyInvalidStatusCodeException TruncatedSend()
    {
        return VsrError.Exception(VsrError.INVALID_COMMAND, "The SendMessages body is truncated.");
    }

    private static SendTarget PartitionTarget(int code, ReadOnlySpan<byte> body)
    {
        if (code == CommandCodes.SEND_MESSAGES_CODE)
        {
            return ParseSendTarget(body, out _);
        }

        if (body.IsEmpty)
        {
            throw TruncatedSend();
        }
        var group = body[0] == ConsumerGroupWireKind;
        var position = 1;
        _ = ReadIdentifier(body, ref position);
        var streamId = ReadIdentifier(body, ref position);
        var topicId = ReadIdentifier(body, ref position);
        if (position + 1 + sizeof(uint) > body.Length)
        {
            throw TruncatedSend();
        }
        var present = body[position++] != 0;
        if (!present && (code is CommandCodes.STORE_CONSUMER_OFFSET_CODE or CommandCodes.DELETE_CONSUMER_OFFSET_CODE
            || code is CommandCodes.POLL_MESSAGES_CODE or CommandCodes.POLL_MESSAGES_DEFERRED_CODE && group))
        {
            throw VsrError.Exception(VsrError.INVALID_COMMAND, "This partition request requires an explicit partition id.");
        }
        var partitionId = present ? BinaryPrimitives.ReadUInt32LittleEndian(body[position..]) : 0;
        return new SendTarget(new PartitionRouteKey(streamId, topicId, partitionId), null);
    }

    private static byte[] RouteQuery(PartitionRouteKey key)
    {
        var query = new byte[IdentifierPrefixSize * 2 + key.StreamId.Length + key.TopicId.Length + sizeof(uint)];
        query.AsSpan().WriteBytesFromStreamAndTopicIdentifiers(key.StreamId, key.TopicId);
        BinaryPrimitives.WriteUInt32LittleEndian(query.AsSpan(query.Length - sizeof(uint)), key.PartitionId);
        return query;
    }

    /// <summary>
    ///     The context of a request of one partition history. The server refuses incarnation 0 with
    ///     HistoryUnavailable. A fully zero context carries nothing, so it takes the context of the route, as a
    ///     request without one does. Any other context of incarnation 0 takes only the incarnation of the route and
    ///     keeps its owner generation and metadata op, so the owner check of the server still applies. A named
    ///     context stays as it is, so every later attempt of a request names the same history.
    /// </summary>
    private static PartitionContext HistoryContext(PartitionContext? caller, PartitionContext route)
    {
        if (caller is not { } context || context == default)
        {
            return route;
        }

        return context.Incarnation == 0 ? context with { Incarnation = route.Incarnation } : context;
    }

    private Task<IMemoryOwner<byte>> SendRoutedAsync(int code, SendTarget target,
        ReadOnlyMemory<byte> payload, PartitionContext? context, CancellationToken token, TimeSpan? timeout = null,
        ulong? startedUnder = null, bool admitted = false) =>
        RunClientOperationAsync(code, payload, context, target, token, timeout: timeout, startedUnder: startedUnder,
            admitted: admitted);

    private async Task<IMemoryOwner<byte>> RunClientOperationAsync(int code, ReadOnlyMemory<byte> payload,
        PartitionContext? context, SendTarget? target, CancellationToken token, ClientOperation? retained = null,
        TimeSpan? timeout = null, ulong? startedUnder = null, byte? replica = null, bool admitted = false,
        SendSelection? selection = null, Action<ulong>? onCompletedGeneration = null,
        PooledFrameBuffer? preFramed = null)
    {
        var budget = timeout ?? TimeSpan.FromMilliseconds(VsrRequestTimeoutMs);
        if (budget <= TimeSpan.Zero || budget.TotalMilliseconds > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout));
        }
        var budgetMs = (int)budget.TotalMilliseconds;
        var pooledCancellation = !token.CanBeCanceled;
        var cancellation = pooledCancellation
            ? CancellationSourcePool.Rent(budgetMs)
            : CancellationTokenSource.CreateLinkedTokenSource(token, _clientLifetime.Token);
        CancellationTokenRegistration lifetimeReg = default;
        if (pooledCancellation)
        {
            lifetimeReg = _clientLifetime.Token.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(),
                cancellation);
        }
        else
        {
            cancellation.CancelAfter(budget);
        }
        var started = Stopwatch.GetTimestamp();
        var deadline = Environment.TickCount64 + budgetMs;
        var captured = retained?.Context ?? context;
        var operation = retained;
        SessionFrame? frame = retained?.Identity;
        // A call that started before its request was encoded keeps the generation it started under, so a sign-in or
        // sign-out by the caller meanwhile ends it.
        var generation = retained?.Generation ?? startedUnder ?? _consensusSession.Generation;
        var retainable = VsrOperations.ForCode(code) is not (VsrOperation.NonReplicated or VsrOperation.Register or VsrOperation.Logout);
        var progress = IsProgressPoll(code, payload.Span);
        var fetchLanes = progress && code == CommandCodes.FETCH_MESSAGES_CODE ? FetchProgressLanes(payload.Span) : null;
        var commits = code == CommandCodes.FETCH_MESSAGES_CODE && TcpContracts.FetchAutoCommits(payload.Span);
        var committing = TcpContracts.ReadAutoCommits(code, payload.Span);
        var deferred = DeferredBudget.Read(code, payload.Span);
        // A progress poll spends its budget in the frame of its lane. Any other deferred call spends it in a copy,
        // so the caller's buffer keeps what the caller encoded.
        var deferredBody = deferred is not null && !progress ? payload.ToArray() : null;
        if (deferredBody is not null)
        {
            payload = deferredBody;
        }
        var leased = false;
        var refreshHistory = selection is null && code == CommandCodes.SEND_MESSAGES_CODE && context is null
            && retained is null;
        var retryDelay = LifecycleRetryIntervalMs;
        var routingRetries = 0;
        var lastWasNotPrimary = false;
        var askMetadataPrimaryFirst = false;
        var rosterRead = false;
        var checkedMetadataPrimary = selection?.PrimaryChecks;
        (byte Primary, ulong Epoch)? refreshedRoute = null;
        var terminal = false;
        var frameAcquired = false;
        var mayHaveCommitted = false;
        var startOver = false;
        IggyInvalidStatusCodeException? refusal = null;
        IggyInvalidStatusCodeException? rejection = null;
        try
        {
            // A fetch of a client with a rack took its slot before it tried a replica, so its fallback here does not
            // queue behind other fetches for a second one.
            if (deferred is not null && !admitted)
            {
                await _deferredRequests.WaitAsync(cancellation.Token);
                leased = true;
            }
            while (true)
            {
                CachedRoute? route = null;
                var sending = false;
                try
                {
                    if (retained is null && operation is not { Uncertain: true })
                    {
                        // A call that cannot have been applied yet waits for a session recovery, and starts over
                        // under the session that continues its own, in the lane it holds.
                        while (SignInRecovery() is { } recovery)
                        {
                            await recovery.WaitAsync(cancellation.Token);
                        }
                        startOver |= _consensusSession.Successor(generation) is { } successor && successor != generation;
                    }
                    if (_consensusSession.Ended(generation) is { } ended)
                    {
                        throw ended;
                    }
                    if (startOver)
                    {
                        startOver = false;
                        if (operation is not null)
                        {
                            var restartBody = operation.Body.ToArray();
                            operation.SetCancelTarget(null);
                            if (frameAcquired)
                            {
                                operation.Frame.Release();
                                frameAcquired = false;
                            }
                            operation = await _mutations.RestartAsync(operation, restartBody, cancellation.Token);
                            _mutations.Acquire(operation);
                            frameAcquired = true;
                            operation.SetCancelTarget(cancellation);
                        }
                        frame = operation?.Identity;
                        generation = operation?.Generation ?? _consensusSession.Successor(generation) ?? generation;
                    }
                    if (target is { } partition)
                    {
                        PartitionContext? staleKnown = null;
                        if (operation is null && fetchLanes is null && (retainable || progress))
                        {
                            // A context of incarnation 0 takes the incarnation of the route, so only the route names
                            // its lane. Lane (0, 0) is the metadata lane.
                            PartitionContext? known = captured is { Incarnation: not 0 } ? captured : null;
                            lock (_pollRoutingGate)
                            {
                                if (known is null && _partitionRoutes.TryGetValue(partition.Key, out var cachedRoute)
                                    && cachedRoute.Generation == generation)
                                {
                                    if (!cachedRoute.Stale && cachedRoute.Route.MetadataOp >= _metadataWatermark)
                                    {
                                        known = cachedRoute.Route.Context;
                                    }
                                    else
                                    {
                                        staleKnown = cachedRoute.Route.Context;
                                    }
                                }
                            }
                            if (known is { } knownContext)
                            {
                                _mutations.ThrowIfRetained(new MutationLane(knownContext.Incarnation,
                                    partition.Key.PartitionId, progress));
                            }
                        }
                        try
                        {
                            route = await GetPartitionRouteAsync(partition.Key, partition.Query, deadline,
                                cancellation.Token, ref checkedMetadataPrimary, askMetadataPrimaryFirst);
                        }
                        catch when (staleKnown is { } fallbackContext)
                        {
                            _mutations.ThrowIfRetained(new MutationLane(fallbackContext.Incarnation,
                                partition.Key.PartitionId, progress));
                            throw;
                        }
                        askMetadataPrimaryFirst = false;
                        if (operation is null && selection?.KeyHash is { } hash)
                        {
                            if ((selection.PartitionCount == 0 || route.Route.MetadataOp > selection.PartitionCountOp)
                                && route.Route.PartitionsCount > 0)
                            {
                                selection.PartitionCount = route.Route.PartitionsCount;
                                selection.PartitionCountOp = route.Route.MetadataOp;
                            }

                            var count = selection.PartitionCount;
                            if (count > 0 && hash % count != partition.Key.PartitionId)
                            {
                                cancellation.Token.ThrowIfCancellationRequested();
                                if (Environment.TickCount64 >= deadline)
                                {
                                    if (refusal is not null)
                                    {
                                        ExceptionDispatchInfo.Throw(refusal);
                                    }
                                    throw PollNotAccepted();
                                }

                                var key = partition.Key with { PartitionId = hash % count };
                                BinaryPrimitives.WriteUInt32LittleEndian(selection.EncodedPartition.Span, key.PartitionId);
                                target = new SendTarget(key, null);
                                captured = null;
                                continue;
                            }
                        }
                        // A fetch fences each target in its body. Its header names the metadata the session saw, so a
                        // replica that has not applied it answers 58 instead of judging targets on older group state.
                        captured = code == CommandCodes.FETCH_MESSAGES_CODE
                            ? captured ?? route.Route.Context
                            : HistoryContext(captured, route.Route.Context);
                    }
                    else
                    {
                        captured ??= new PartitionContext(0, 0, _metadataWatermark);
                    }
                    EnsureOperationSession(code, generation);
                    if (operation is null && (retainable || progress))
                    {
                        var lane = target is { } selected
                            ? new MutationLane(captured.Value.Incarnation, selected.Key.PartitionId, progress)
                            : MutationLane.Metadata;
                        operation = await (fetchLanes is null
                            ? _mutations.EnterAsync(lane, code, payload, captured.Value, retainable, generation,
                                cancellation.Token, preFramed)
                            : _mutations.EnterAsync(fetchLanes, code, payload, captured.Value, retainable, generation,
                                cancellation.Token, preFramed));
                        preFramed = null;
                        _mutations.Acquire(operation);
                        frameAcquired = true;
                        operation.SetCancelTarget(cancellation);
                        frame = operation.Identity;
                        generation = operation.Generation;
                    }
                    frame ??= _consensusSession.Resolve(VsrOperations.ForCode(code));
                    VsrConnection connection;
                    if (route is not null)
                    {
                        if (await FindReadyReplicaAsync(route.Route.PrimaryReplica, cancellation.Token) is not { } primary)
                        {
                            if (target is { } waiting)
                            {
                                RemovePartitionRoute(waiting.Key);
                            }
                            var destination = (route.Route.PrimaryReplica, route.Route.ConfigurationEpoch);
                            if (refreshedRoute != destination && NeedsRosterRefresh(route.Route.PrimaryReplica))
                            {
                                refreshedRoute = destination;
                                await RefreshPartitionRosterAsync(deadline, cancellation.Token);
                            }
                            await Task.Delay(PollRoutingRetryDelay(routingRetries++, Random.Shared.NextDouble()), cancellation.Token);
                            continue;
                        }
                        connection = primary;
                    }
                    else if (replica is { } chosen)
                    {
                        if (await FindReadyReplicaAsync(chosen, cancellation.Token) is not { } ready)
                        {
                            bool known;
                            lock (_pollRoutingGate)
                            {
                                known = _replicaLinks.ContainsKey(chosen);
                            }
                            if (!known && rosterRead)
                            {
                                throw VsrError.Exception(VsrError.INVALID_IDENTIFIER,
                                    $"Cluster metadata names no replica {chosen}.");
                            }
                            if (!rosterRead)
                            {
                                rosterRead = true;
                                await RefreshPartitionRosterAsync(deadline, cancellation.Token);
                                continue;
                            }
                            await Task.Delay(PollRoutingRetryDelay(routingRetries++, Random.Shared.NextDouble()), cancellation.Token);
                            continue;
                        }
                        connection = ready;
                    }
                    else if (_metadataReplica is { } metadataPrimary)
                    {
                        if (await FindReadyReplicaAsync(metadataPrimary, cancellation.Token) is not { } primary)
                        {
                            await Task.Delay(PollRoutingRetryDelay(routingRetries++, Random.Shared.NextDouble()), cancellation.Token);
                            await RefreshPartitionRosterAsync(deadline, cancellation.Token);
                            continue;
                        }
                        connection = primary;
                    }
                    else
                    {
                        connection = ReadyReplicaLinks().FirstOrDefault() ?? throw new NotConnectedException();
                    }
                    EnsureOperationSession(code, generation);
                    if (operation is not null && !_mutations.Owns(operation))
                    {
                        throw PollNotAccepted();
                    }
                    cancellation.Token.ThrowIfCancellationRequested();
                    if (refusal is not null && Environment.TickCount64 >= deadline)
                    {
                        ExceptionDispatchInfo.Throw(refusal);
                    }
                    refusal = null;
                    if (deferred is { } deferredBudget)
                    {
                        deferredBudget.Spend(
                            operation is null ? deferredBody : operation.Frame.BodySpan,
                            budget, Stopwatch.GetElapsedTime(started));
                    }
                    sending = true;
                    // A read that commits can store its offset before a cancel reaches the server, so once it goes
                    // out the caller's cancel only asks the server to cancel it. Its reply, its deadline, or the end
                    // of the client or the lane ends the call.
                    using var unattended = committing && operation is not null
                        ? CancellationTokenSource.CreateLinkedTokenSource(_clientLifetime.Token,
                            operation.LifetimeToken)
                        : null;
                    var attempt = operation is null
                        ? await connection.SendAttemptAsync(code, payload, deadline, deadline, HasSensitiveReply(code),
                            cancellation.Token, retryTransient: false, context: captured.Value, retainedFrame: frame)
                        : await connection.SendFrameAsync(operation, deadline, HasSensitiveReply(code),
                            unattended?.Token ?? cancellation.Token, unattended is null ? default : token);
                    if (unattended is not null && token.IsCancellationRequested
                        && attempt.Error is IggyInvalidStatusCodeException
                        {
                            FromServer: true, StatusCode: VsrError.TRANSIENT_NOT_ACCEPTED
                        })
                    {
                        // The cancel won before the read stored anything.
                        throw new OperationCanceledException(token);
                    }
                    if (committing && attempt.RequestStarted)
                    {
                        mayHaveCommitted = attempt.Error is not IggyInvalidStatusCodeException { FromServer: true } refusalStatus
                            || !CommitErrorScope.Request.ProvesNothingStored(refusalStatus.StatusCode);
                    }
                    if (mayHaveCommitted && attempt.Error is not null)
                    {
                        if (IsSessionFailure(attempt.Error))
                        {
                            ScheduleSessionRecovery(generation);
                        }
                        throw new VsrFetchProgressUncertainException(operation!.Identity.RequestId, attempt.Error);
                    }
                    if (attempt.Error is null)
                    {
                        if (operation is { Uncertain: true } && !attempt.Committed)
                        {
                            attempt.Response?.Dispose();
                            throw new VsrRequestOutcomeUnknownException(
                                VsrError.Exception(VsrError.TRANSIENT_NOT_COMMITTED, "The reply does not prove commit."),
                                operation.Identity.RequestId);
                        }
                        var response = attempt.Response!;
                        if (commits && operation is not null)
                        {
                            try
                            {
                                var sections = BinaryMapper.ReadFetchSections(response.Memory.Span);
                                HashSet<uint>? uncertain = null;
                                for (var i = 0; i < sections.Length; i++)
                                {
                                    var section = sections[i];
                                    var isRequested = false;
                                    for (var j = 0; j < fetchLanes!.Length; j++)
                                    {
                                        if (fetchLanes[j].PartitionId == section.PartitionId)
                                        {
                                            isRequested = true;
                                            break;
                                        }
                                    }
                                    if (!isRequested)
                                    {
                                        throw new MalformedResponseException("Fetch reply names an unrequested partition.");
                                    }
                                    if (section.Status != 0
                                        && !CommitErrorScope.Section.ProvesNothingStored((int)section.Status))
                                    {
                                        (uncertain ??= []).Add(section.PartitionId);
                                    }
                                }
                                if (uncertain is not null)
                                {
                                    _mutations.RetainFetch(operation, uncertain);
                                    response = new FetchProgressReply(response, operation.Identity.RequestId, uncertain);
                                }
                                mayHaveCommitted = false;
                                if (_consensusSession.Ended(generation) is { } replySessionEnded)
                                {
                                    if (uncertain is not null)
                                    {
                                        throw new VsrFetchProgressUncertainException(operation.Identity.RequestId,
                                            replySessionEnded);
                                    }
                                    if (replySessionEnded is IggyInvalidStatusCodeException endedStatus)
                                    {
                                        throw new IggyInvalidStatusCodeException(endedStatus.StatusCode,
                                            endedStatus.Message, endedStatus.FromServer)
                                        {
                                            Committed = true,
                                            CommandCode = code
                                        };
                                    }
                                    ExceptionDispatchInfo.Throw(replySessionEnded);
                                }
                            }
                            catch
                            {
                                response.Dispose();
                                throw;
                            }
                        }
                        mayHaveCommitted = false;
                        terminal = true;
                        if (route is not null)
                        {
                            Volatile.Write(ref route.ConfirmedAt, Environment.TickCount64);
                        }
                        if (code is CommandCodes.CHANGE_PASSWORD_CODE or CommandCodes.UPDATE_RESOURCE_CODE)
                        {
                            RefreshCommittedCredentials(code, (operation?.Body ?? payload).Span, generation);
                        }
                        onCompletedGeneration?.Invoke(generation);
                        return response;
                    }
                    if (IsSessionFailure(attempt.Error))
                    {
                        ScheduleSessionRecovery(generation);
                    }
                    if (attempt.Error is IggyInvalidStatusCodeException status)
                    {
                        status.CommandCode = code;
                        if (replica is null && status.FromServer && !status.Committed && IsNamespaceMiss(status.StatusCode)
                            && !await IsMetadataPrimaryAsync(connection, deadline, cancellation.Token,
                                checkedMetadataPrimary ??= []))
                        {
                            // The backup refused the frame before admission, so the same frame goes out again. A
                            // lookup asks the primary of the stale route first, which is this backup, so the next
                            // one starts at the metadata primary.
                            askMetadataPrimaryFirst = true;
                            status = VsrError.FromServer(VsrError.TRANSIENT_NOT_ACCEPTED,
                                "A backup replica does not know the stream, topic or partition yet.");
                            status.CommandCode = code;
                        }
                        if (operation is not null
                            && (status.StatusCode == VsrError.TRANSIENT_NOT_COMMITTED
                                || attempt.RequestStarted && (!status.FromServer || status.StatusCode == VsrError.REQUEST_TOO_OLD)))
                        {
                            if (!operation.Retainable)
                            {
                                throw new VsrRequestOutcomeUnknownException(status);
                            }
                            operation.Uncertain = true;
                        }
                        if (operation is { Uncertain: true } && !status.Committed
                            && status.StatusCode is not (VsrError.TRANSIENT_NOT_COMMITTED or VsrError.TRANSIENT_NOT_ACCEPTED or VsrError.NOT_PRIMARY
                                or VsrError.FREE_SPACE_RESERVE_REACHED))
                        {
                            throw new VsrRequestOutcomeUnknownException(status, operation.Identity.RequestId);
                        }
                        if (status.Committed && operation is { Uncertain: true })
                        {
                            terminal = true;
                            rejection = status;
                        }
                        if (status.StatusCode is VsrError.HISTORY_UNAVAILABLE or VsrError.CONSUMER_GROUP_PARTITION_NOT_OWNED
                            && target is { } staleHistory)
                        {
                            RemovePartitionRoute(staleHistory.Key);
                        }
                        if (operation is not { Uncertain: true } && status.FromServer
                            && status.StatusCode is VsrError.HISTORY_UNAVAILABLE or VsrError.LIFECYCLE_BUSY)
                        {
                            operation?.SetCancelTarget(null);
                        }
                        ExceptionDispatchInfo.Throw(status);
                    }
                    if (attempt.RequestStarted && (retainable || progress || !VsrOperations.IsReplaySafeRead(code, payload.Span)))
                    {
                        if (operation is { Retainable: true })
                        {
                            operation.Uncertain = true;
                        }
                        else
                        {
                            throw new VsrRequestOutcomeUnknownException(attempt.Error);
                        }
                    }
                    if (attempt.Error is OperationCanceledException)
                    {
                        ExceptionDispatchInfo.Throw(attempt.Error);
                    }
                    if (!VsrConnection.IsConnectionException(attempt.Error))
                    {
                        throw operation is { Uncertain: true }
                            ? new VsrRequestOutcomeUnknownException(attempt.Error, operation.Identity.RequestId)
                            : CallerError(attempt.Error);
                    }
                    if (target is { } failed)
                    {
                        RemovePartitionRoute(failed.Key);
                    }
                    lastWasNotPrimary = false;
                    await Task.Delay(PollRoutingRetryDelay(routingRetries++, Random.Shared.NextDouble()), cancellation.Token);
                }
                // A fetch names several partitions and its refusal as not primary does not say
                // which one moved, so the caller looks up every route of the call again.
                catch (IggyInvalidStatusCodeException error) when (error.StatusCode is
                    VsrError.TRANSIENT_NOT_ACCEPTED or VsrError.TRANSIENT_NOT_COMMITTED
                    or VsrError.DEFERRED_POLL_CAPACITY_EXCEEDED or VsrError.FREE_SPACE_RESERVE_REACHED
                    || error.StatusCode == VsrError.NOT_PRIMARY && replica is null
                    && code != CommandCodes.FETCH_MESSAGES_CODE)
                {
                    if (generation != _consensusSession.Generation && retained is null
                        && operation is not { Uncertain: true } && ResumesUnderNewSession(generation))
                    {
                        continue;
                    }
                    if (error.FromServer && error.CommandCode == code)
                    {
                        refusal = error;
                        if (error.StatusCode == VsrError.NOT_PRIMARY)
                        {
                            // Neither 58 nor 89 admitted the call, so the deadline reports both as 58.
                            refusal = VsrError.FromServer(VsrError.TRANSIENT_NOT_ACCEPTED,
                                "No replica admitted the call as its primary.");
                            refusal.CommandCode = code;
                        }
                    }
                    var retryImmediately = error.StatusCode == VsrError.NOT_PRIMARY && !lastWasNotPrimary;
                    lastWasNotPrimary = error.StatusCode == VsrError.NOT_PRIMARY;
                    var pause = retryImmediately ? TimeSpan.Zero
                        : PollRoutingRetryDelay(routingRetries++, Random.Shared.NextDouble());
                    pause = RefusalPauseHook?.Invoke(pause) ?? pause;
                    if (generation != _consensusSession.Generation
                        || Environment.TickCount64 + (long)pause.TotalMilliseconds >= deadline)
                    {
                        if (generation == _consensusSession.Generation && refusal is not null)
                        {
                            ExceptionDispatchInfo.Throw(refusal);
                        }
                        if (_consensusSession.Ended(generation) is { } ended)
                        {
                            throw ended;
                        }
                        throw;
                    }
                    // A full server refuses a deferred request, and a primary below its free-space reserve a send, on
                    // the right route, so the route is kept.
                    if (target is { } failed
                        && error.StatusCode is not (VsrError.DEFERRED_POLL_CAPACITY_EXCEEDED
                            or VsrError.FREE_SPACE_RESERVE_REACHED))
                    {
                        RemovePartitionRoute(failed.Key, error.StatusCode == VsrError.NOT_PRIMARY ? route : null);
                    }
                    await Task.Delay(pause, cancellation.Token);
                    if (target is null && replica is null && !askMetadataPrimaryFirst)
                    {
                        try
                        {
                            await RefreshPartitionRosterAsync(deadline, cancellation.Token);
                        }
                        catch (Exception refreshError) when (retained is null && operation is not { Uncertain: true }
                            && (refreshError is NotConnectedException || IsSessionFailure(refreshError) || IsSignInRefusal(refreshError))
                            && ResumesUnderNewSession(generation))
                        {
                            // The refused call was never admitted, so the next pass waits for the new session.
                        }
                    }
                    if (target is null)
                    {
                        askMetadataPrimaryFirst = false;
                    }
                }
                catch (Exception error) when (!sending && retained is null && operation is not { Uncertain: true }
                    && (error is NotConnectedException || IsSessionFailure(error) || IsSignInRefusal(error))
                    && (ResumesUnderNewSession(generation) || _consensusSession.Ended(generation) is not null))
                {
                    // The session ended before the call was sent. The next pass waits for the new one. A call that no
                    // session can take ends here: the check that ends it on the next pass throws into this catch, and
                    // a not connected end would come back to it with no wait.
                    if (_consensusSession.Ended(generation) is { } ended)
                    {
                        if (ended is NotConnectedException && IsSessionFailure(error))
                        {
                            ExceptionDispatchInfo.Throw(CallerError(error));
                        }
                        throw ended;
                    }
                }
                catch (IggyInvalidStatusCodeException error) when (retained is null
                    && operation is not { Uncertain: true } && error.StatusCode == VsrError.HISTORY_UNAVAILABLE && refreshHistory)
                {
                    lastWasNotPrimary = false;
                    refreshHistory = false;
                    if (target is { } failed)
                    {
                        RemovePartitionRoute(failed.Key);
                    }
                    if (operation is not null)
                    {
                        payload = operation.Body.ToArray();
                        operation.SetCancelTarget(null);
                        _mutations.Complete(operation);
                        if (frameAcquired)
                        {
                            operation.Frame.Release();
                            frameAcquired = false;
                        }
                        operation = null;
                    }
                    captured = null;
                    frame = null;
                    refusal = error;
                }
                catch (IggyInvalidStatusCodeException error) when (retained is null
                    && operation is not { Uncertain: true }
                    && error.FromServer && error.CommandCode == code
                    && error.StatusCode == VsrError.LIFECYCLE_BUSY)
                {
                    if (!ResumesUnderNewSession(generation))
                    {
                        EnsureOperationSession(code, generation);
                    }
                    lastWasNotPrimary = false;
                    terminal = false;
                    refusal = error;
                    startOver = true;
                    await Task.Delay(retryDelay, cancellation.Token);
                    retryDelay = Math.Min(retryDelay * 2, LifecycleRetryMaxIntervalMs);
                }
            }
        }
        catch (Exception error) when (operation?.FetchProgress is not null && mayHaveCommitted)
        {
            _mutations.RetainFetch(operation);
            throw error is VsrFetchProgressUncertainException ? error
                : new VsrFetchProgressUncertainException(operation.Identity.RequestId, error);
        }
        catch (Exception error) when (operation is { Retainable: true, Uncertain: true }
            && !(error is OperationCanceledException && retained is { IsLifetimeCancellationRequested: true })
            && error is not IggyInvalidStatusCodeException { Committed: true })
        {
            if (retained is null || _mutations.Owns(retained))
            {
                _mutations.Retain(operation);
            }
            throw error is VsrRequestOutcomeUnknownException ? error
                : new VsrRequestOutcomeUnknownException(error, operation.Identity.RequestId);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            if (generation == _consensusSession.Generation && refusal is not null)
            {
                ExceptionDispatchInfo.Throw(refusal);
            }
            throw _consensusSession.Ended(generation)
                ?? (replica is { } chosen ? ReplicaNotAccepted(chosen) : PollNotAccepted());
        }
        catch (Exception error) when (error is IOException or SocketException
            && refusal is not null
            && generation == _consensusSession.Generation
            && Environment.TickCount64 >= deadline)
        {
            ExceptionDispatchInfo.Throw(refusal);
            throw;
        }
        finally
        {
            if (selection is not null)
            {
                selection.PrimaryChecks = checkedMetadataPrimary;
                selection.EncodedPartition = default;
            }
            if (leased)
            {
                _deferredRequests.Release();
            }
            operation?.SetCancelTarget(null);
            lifetimeReg.Dispose();
            if (pooledCancellation)
            {
                CancellationSourcePool.Return(cancellation);
            }
            else
            {
                cancellation.Dispose();
            }
            if (terminal && retained is not null)
            {
                _mutations.Prove(retained, rejection);
            }
            else if (operation is not null && retained is null && (terminal || !operation.Retained))
            {
                _mutations.Complete(operation);
            }
            if (operation is not null && frameAcquired)
            {
                operation.Frame.Release();
            }
        }
    }

    /// <inheritdoc />
    public async Task ResolveOperationAsync(ulong operationId, TimeSpan timeout, CancellationToken token = default)
    {
        if (timeout <= TimeSpan.Zero || timeout.TotalMilliseconds > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout));
        }
        if (_mutations.AcquireRetained(operationId) is not { } operation)
        {
            _mutations.RepeatProvedOutcome(operationId);
            return;
        }
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(token, operation.LifetimeToken);
        cancellation.CancelAfter(timeout);
        var deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
        var acquired = false;
        var replaying = false;
        try
        {
            await operation.Resolution.WaitAsync(cancellation.Token);
            acquired = true;
            if (!_mutations.BeginReplay(operation))
            {
                _mutations.RepeatProvedOutcome(operationId);
                return;
            }
            replaying = true;
            var target = operation.Lane == MutationLane.Metadata ? (SendTarget?)null
                : PartitionTarget(operation.Code, operation.Body.Span);
            using var response = await RunClientOperationAsync(operation.Code, operation.Body, operation.Context,
                target, cancellation.Token, operation, TimeSpan.FromMilliseconds(Math.Max(1, deadline - Environment.TickCount64)));
        }
        catch (Exception error) when (error is OperationCanceledException or VsrRequestOutcomeUnknownException
            && !_mutations.Owns(operation))
        {
            // The release of the operation ended the wait: a concurrent replay proved it, or an abandon or a reset
            // dropped it.
            _mutations.RepeatProvedOutcome(operationId);
        }
        catch (OperationCanceledException error)
        {
            throw new VsrRequestOutcomeUnknownException(error, operationId);
        }
        finally
        {
            if (replaying)
            {
                _mutations.EndReplay(operation);
            }
            if (acquired)
            {
                operation.Resolution.Release();
            }
            operation.Frame.Release();
        }
    }

    /// <inheritdoc />
    public Task AbandonOperationAsync(ulong operationId)
    {
        _mutations.Abandon(operationId);
        return Task.CompletedTask;
    }

    private void EnsureOperationSession(int code, ulong generation)
    {
        lock (_pollRoutingGate)
        {
            if (_signInWithdrawn && code != CommandCodes.PING_CODE)
            {
                throw _consensusSession.Ended(generation)
                    ?? VsrError.Exception(VsrError.UNAUTHENTICATED, "An explicit sign-in is required.");
            }
        }
        if (generation != _consensusSession.Generation)
        {
            throw _consensusSession.Ended(generation) ?? PollNotAccepted();
        }
    }

    private static bool IsProgressPoll(int code, ReadOnlySpan<byte> body)
    {
        const int PollTailSize = 14;
        const byte NextStrategy = 5;
        if (code == CommandCodes.FETCH_MESSAGES_CODE)
        {
            return TcpContracts.FetchMovesConsumer(body);
        }

        if (code == CommandCodes.POLL_MESSAGES_DEFERRED_CODE && body.Length >= TcpContracts.DEFERRED_POLL_TAIL_SIZE)
        {
            body = body[..^TcpContracts.DEFERRED_POLL_TAIL_SIZE];
        }
        else if (code != CommandCodes.POLL_MESSAGES_CODE)
        {
            return false;
        }

        return body.Length >= PollTailSize && (body[^1] != 0 || body[^PollTailSize] == NextStrategy);
    }

    // Two fetches that share partitions take their lanes in the same order, so neither waits for the other in a
    // cycle.
    private static MutationLane[] FetchProgressLanes(ReadOnlySpan<byte> body) =>
    [
        .. TcpContracts.FetchTargetFences(body).OrderBy(target => target.PartitionId)
            .Select(target => new MutationLane(target.Incarnation, target.PartitionId, Progress: true))
    ];

    /// <summary>
    ///     Sends one fetch to the primary of the first target. A target without an incarnation takes it from its
    ///     route as <see cref="HistoryContext" /> says, and each target gets the whole byte limit. A section or a
    ///     refusal as not primary, or with a lost history, marks the routes of its partitions stale, so the next
    ///     grouping looks them up again. So does a refusal as not owned, whose route names an old owner generation. A
    ///     refusal of the whole fetch does not name its partition, so it marks all of them. A fetch that an in-sync
    ///     replica in the rack of the client can serve goes to that replica first, as
    ///     <see cref="ReplicaForAsync" /> decides, and to the primary when the replica fails the whole read. Both
    ///     attempts hold the one deferred slot that <see cref="AdmitDeferredAsync" /> takes before the replica is
    ///     picked, within the one request timeout.
    /// </summary>
    private async Task<FetchedMessages> FetchMessagesCoreAsync(Identifier streamId, Identifier topicId,
        IReadOnlyList<(uint PartitionId, PollingStrategy Strategy)> targets, Consumer consumer, uint count,
        bool autoCommit, DeferredPollOptions options, CancellationToken token, ulong generation)
    {
        var started = Stopwatch.GetTimestamp();
        var deadline = Environment.TickCount64 + (long)options.RequestTimeout.TotalMilliseconds;
        // A link drops a reply wider than it reads, so the records get what the frame leaves after the table.
        var records = _configuration.MaxResponseFrameSize - VsrHeader.HEADER_SIZE - FetchedMessages.HeadSize(targets.Count);
        if (records < DeferredPollOptions.MIN_MAX_BYTES)
        {
            throw VsrError.Exception(VsrError.INVALID_SIZE_BYTES,
                $"A reply frame of {_configuration.MaxResponseFrameSize} bytes cannot hold a fetch of {targets.Count} partitions.");
        }

        var fenced = new (uint PartitionId, PollingStrategy Strategy)[targets.Count];
        for (var index = 0; index < fenced.Length; index++)
        {
            var (partitionId, strategy) = targets[index];
            var key = new PartitionRouteKey(streamId, topicId, partitionId);
            if (strategy.Context is not { Incarnation: not 0 })
            {
                var route = await GetPartitionRouteAsync(key, null, deadline, token);
                strategy = strategy.WithContext(HistoryContext(strategy.Context, route.Route.Context));
            }

            fenced[index] = (partitionId, strategy);
        }

        DeferredPollOptions Left() => options.Remaining(Stopwatch.GetElapsedTime(started)) with
        {
            MaxBytes = Math.Min(options.MaxBytes, (uint)records)
        };
        var admitted = false;
        try
        {
            if (_configuration.ClientRack is not null)
            {
                await AdmitDeferredAsync(deadline, generation, token);
                admitted = true;
            }
            if (await ReplicaForAsync(streamId, topicId, fenced, consumer, autoCommit, deadline, token) is { } replica)
            {
                var replicaLeft = Left();
                // The replica refuses a fetch without the reply margin, as the primary path refuses to send it.
                if (replicaLeft.RequestTimeoutUs < DeferredPollOptions.REPLY_MARGIN_US)
                {
                    throw PollNotAccepted();
                }
                if (await FetchFromReplicaAsync(replica, new TopicKey(streamId, topicId), fenced,
                        TcpContracts.FetchMessages(consumer, streamId, topicId, replicaLeft, count, autoCommit,
                            replicaLeft.MaxBytes, fenced), deadline, generation, token) is { } served)
                {
                    return served;
                }
            }

            var left = Left();
            var first = new PartitionRouteKey(streamId, topicId, targets[0].PartitionId);
            IMemoryOwner<byte> reply;
            try
            {
                reply = await SendRoutedAsync(CommandCodes.FETCH_MESSAGES_CODE, new SendTarget(first, null),
                    TcpContracts.FetchMessages(consumer, streamId, topicId, left, count, autoCommit, left.MaxBytes,
                        fenced),
                    new PartitionContext(0, 0, _metadataWatermark), token, left.RequestTimeout, generation, admitted);
            }
            catch (IggyInvalidStatusCodeException error) when (error.StatusCode is VsrError.NOT_PRIMARY
                                                                   or VsrError.HISTORY_UNAVAILABLE
                                                                   or VsrError.CONSUMER_GROUP_PARTITION_NOT_OWNED)
            {
                RemoveFetchRoutes(streamId, topicId, targets.Select(target => target.PartitionId));

                throw;
            }

            FetchedMessages fetched;
            try
            {
                fetched = BinaryMapper.MapFetchedMessages(reply, _configuration.MessageEncryptor);
            }
            catch
            {
                reply.Dispose();
                throw;
            }

            List<uint>? failed = null;
            foreach (var section in fetched.Sections)
            {
                if (section.Status is (uint)VsrError.NOT_PRIMARY or (uint)VsrError.HISTORY_UNAVAILABLE
                    or (uint)VsrError.CONSUMER_GROUP_PARTITION_NOT_OWNED)
                {
                    (failed ??= []).Add(section.PartitionId);
                }
            }
            if (failed is not null)
            {
                RemoveFetchRoutes(streamId, topicId, failed);
            }

            return fetched;
        }
        finally
        {
            if (admitted)
            {
                _deferredRequests.Release();
            }
        }
    }

    /// <summary>
    ///     <paramref name="targets" /> grouped by the primary of <paramref name="partitionOf" /> and split to fit one
    ///     fetch each, keeping their order. A lookup that no replica answers is retried until
    ///     <paramref name="deadline" />. A client with a rack also groups them by the node that reads them, the
    ///     primary or an in-sync replica in the rack, so every group still shares one primary.
    /// </summary>
    private async Task<List<T[]>> ReadinessGroupsAsync<T>(Identifier streamId, Identifier topicId,
        IReadOnlyList<T> targets, Func<T, uint> partitionOf, long deadline, CancellationToken token)
    {
        var primaries = new byte[targets.Count];
        var lookups = new ParallelOptions { MaxDegreeOfParallelism = MaxRouteLookupsInFlight, CancellationToken = token };
        for (var retries = 0; ; retries++)
        {
            try
            {
                await Parallel.ForEachAsync(Enumerable.Range(0, targets.Count), lookups, async (index, lookup) =>
                {
                    var key = new PartitionRouteKey(streamId, topicId, partitionOf(targets[index]));
                    var route = await GetPartitionRouteAsync(key, RouteQuery(key), deadline, lookup);
                    primaries[index] = route.Route.PrimaryReplica;
                });
                var readers = await ReadNodesAsync(streamId, topicId, [.. targets.Select(partitionOf)], primaries,
                    deadline, token);
                return
                [
                    .. targets.Select((target, index) => (Primary: primaries[index], Reader: readers[index],
                            Target: target))
                        .GroupBy(entry => (entry.Primary, entry.Reader), entry => entry.Target)
                        .OrderBy(group => group.Key.Primary).ThenBy(group => group.Key.Reader)
                        .SelectMany(group => group.Chunk(TcpContracts.MAX_PARTITIONS_PER_REQUEST))
                ];
            }
            catch (Exception error) when (error is not NotConnectedException and not ObjectDisposedException
                && (VsrConnection.IsConnectionException(error)
                    || error is IggyInvalidStatusCodeException { StatusCode: VsrError.TRANSIENT_NOT_ACCEPTED or VsrError.NOT_PRIMARY }))
            {
                var pause = PollRoutingRetryDelay(retries, Random.Shared.NextDouble());
                if (Environment.TickCount64 + (long)pause.TotalMilliseconds >= deadline)
                {
                    throw PollNotAccepted();
                }
                await Task.Delay(pause, token);
            }
        }
    }

    private ValueTask<CachedRoute> GetPartitionRouteAsync(PartitionRouteKey key, byte[]? query,
        long deadline, CancellationToken token)
    {
        Dictionary<VsrConnection, (bool IsPrimary, ulong? RosterCommit)>? checks = null;
        return GetPartitionRouteAsync(key, query, deadline, token, ref checks);
    }

    private ValueTask<CachedRoute> GetPartitionRouteAsync(PartitionRouteKey key, byte[]? query,
        long deadline, CancellationToken token,
        ref Dictionary<VsrConnection, (bool IsPrimary, ulong? RosterCommit)>? checkedMetadataPrimary,
        bool askMetadataPrimaryFirst = false)
    {
        CachedRoute? previous;
        lock (_pollRoutingGate)
        {
            if (_signInWithdrawn)
            {
                throw _consensusSession.Ended(_consensusSession.Generation)
                    ?? VsrError.Exception(VsrError.UNAUTHENTICATED, "An explicit sign-in is required.");
            }
            if (_partitionRoutes.TryGetValue(key, out previous) && IsUsable(previous))
            {
                return ValueTask.FromResult(previous);
            }
        }

        return LookupPartitionRouteAsync(key, query ?? RouteQuery(key), deadline, token, previous,
            askMetadataPrimaryFirst, checkedMetadataPrimary ??= []);
    }

    private async ValueTask<CachedRoute> LookupPartitionRouteAsync(PartitionRouteKey key, ReadOnlyMemory<byte> query,
        long deadline, CancellationToken token, CachedRoute? previous, bool askMetadataPrimaryFirst,
        Dictionary<VsrConnection, (bool IsPrimary, ulong? RosterCommit)> checkedMetadataPrimary)
    {
        if (Volatile.Read(ref _clusterNodeCount) == 0)
        {
            await RefreshPartitionRosterAsync(deadline, token);
        }
        var generation = _consensusSession.Generation;
        var links = ReadyReplicaLinksOrThrow().ToList();
        lock (_pollRoutingGate)
        {
            var preferred = askMetadataPrimaryFirst ? _metadataReplica : previous?.Route.PrimaryReplica ?? _metadataReplica;
            if (preferred is { } replica && _replicaLinks.TryGetValue(replica, out var slot)
                && slot.Connection is { IsReady: true } connection)
            {
                links.Remove(connection);
                links.Insert(0, connection);
            }
        }
        foreach (var connection in links)
        {
            long lookup;
            lock (_pollRoutingGate)
            {
                lookup = _routeSequence;
            }
            var byEpoch = (connection.Protocol & LoginRegister.ROUTES_BY_EPOCH) != 0;
            var code = byEpoch ? CommandCodes.GET_PARTITION_EPOCH_ROUTE_CODE : CommandCodes.GET_PARTITION_ROUTE_CODE;
            var attempt = await connection.SendAttemptAsync(code, query, deadline, deadline, false, token,
                retryTransient: false, context: new PartitionContext(0, 0, _metadataWatermark));
            if (!byEpoch && attempt.Error is IggyInvalidStatusCodeException { StatusCode: VsrError.EPOCH_ROUTES_REQUIRED }
                && _consensusSession.Generation == generation
                && _consensusSession.BindSnapshot() is { } credentials)
            {
                var binding = await BindSessionAsync(connection, credentials.ClientId, credentials.Session, token,
                    secret: credentials.BindSecret);
                binding.Response?.Dispose();
                if (binding.Error is not null)
                {
                    ExceptionDispatchInfo.Throw(CallerError(binding.Error));
                }
                if ((connection.Protocol & LoginRegister.ROUTES_BY_EPOCH) != 0)
                {
                    throw PollNotAccepted();
                }
            }
            if (attempt.Error is not null)
            {
                if (IsSessionFailure(attempt.Error))
                {
                    ScheduleSessionRecovery(generation);
                }
                if (attempt.Error is IggyInvalidStatusCodeException
                    { StatusCode: VsrError.TRANSIENT_NOT_ACCEPTED or VsrError.NOT_PRIMARY }
                    || VsrConnection.IsConnectionException(attempt.Error))
                {
                    continue;
                }
                if (attempt.Error is IggyInvalidStatusCodeException lookupError && IsNamespaceMiss(lookupError.StatusCode)
                    && !await IsMetadataPrimaryAsync(connection, deadline, token, checkedMetadataPrimary))
                {
                    continue;
                }
                ExceptionDispatchInfo.Throw(CallerError(attempt.Error));
            }
            using var response = attempt.Response!;
            var route = BinaryMapper.MapPartitionRoute(response.Memory.Span, byEpoch);
            // A partition without an incarnation is not ready, and every request that named it would be refused with
            // HistoryUnavailable, so the lookup goes on as after a transient refusal.
            if (route.Incarnation == 0)
            {
                continue;
            }
            bool knownReplica;
            lock (_pollRoutingGate)
            {
                knownReplica = _replicaEndpoints.ContainsKey(route.PrimaryReplica);
            }
            if (!knownReplica)
            {
                await RefreshPartitionRosterAsync(deadline, token);
            }
            lock (_pollRoutingGate)
            {
                if (generation != _consensusSession.Generation || !_replicaEndpoints.ContainsKey(route.PrimaryReplica))
                {
                    throw PollNotAccepted();
                }
                _partitionRoutes.TryGetValue(key, out previous);
                if (route.MetadataOp < _metadataWatermark
                    || previous is not null && (route.MetadataOp < previous.Route.MetadataOp
                        || route.Incarnation < previous.Route.Incarnation
                        && (route.MetadataOp == previous.Route.MetadataOp
                            || key.StreamId.Kind == IdKind.Numeric && key.TopicId.Kind == IdKind.Numeric)))
                {
                    continue;
                }
                var aliases = _partitionRoutes.Where(entry => entry.Key.PartitionId == key.PartitionId
                    && entry.Value.Generation == generation && entry.Value.Route.Incarnation == route.Incarnation)
                    .ToArray();
                var direct = _replicaLinks.TryGetValue(route.PrimaryReplica, out var source)
                    && ReferenceEquals(source.Connection, connection);
                if (aliases.Any(entry => !entry.Value.Accepts(route, direct, lookup)))
                {
                    continue;
                }
                foreach (var (alias, cachedAlias) in aliases)
                {
                    _partitionRoutes[alias] = cachedAlias with
                    {
                        Floor = route,
                        RefusedAt = 0,
                        Stale = cachedAlias.Stale || cachedAlias.Route.Version.CompareTo(route.Version) < 0
                    };
                }
                _groupState.SetPartitionCount(new TopicKey(key.StreamId, key.TopicId), route.PartitionsCount,
                    route.MetadataOp);
                var cached = new CachedRoute(generation, route, route, false, checked(++_routeSequence))
                {
                    ConfirmedAt = Environment.TickCount64
                };
                if (_partitionRoutes.Count >= MaxCachedPartitionRoutes && !_partitionRoutes.ContainsKey(key))
                {
                    var oldest = _partitionRoutes.MinBy(entry => entry.Value.Sequence).Key;
                    _partitionRoutes.Remove(oldest);
                }
                _partitionRoutes[key] = cached;
                return cached;
            }
        }
        throw PollNotAccepted();
    }

    /// <summary>
    ///     Whether <paramref name="connection" /> is the link of the metadata primary. Asks the answering node for
    ///     its roster and, if it names itself the leader, asks up to one other ready link so a partitioned old leader
    ///     with a lower metadata commit cannot make a stale miss final.
    /// </summary>
    private async Task<bool> IsMetadataPrimaryAsync(VsrConnection connection, long deadline, CancellationToken token,
        Dictionary<VsrConnection, (bool IsPrimary, ulong? RosterCommit)>? checkedMetadataPrimary = null)
    {
        ulong? commitBefore;
        lock (_pollRoutingGate)
        {
            commitBefore = _rosterCommit;
        }
        if (checkedMetadataPrimary is not null
            && checkedMetadataPrimary.TryGetValue(connection, out var cached)
            && cached.RosterCommit == commitBefore)
        {
            return cached.IsPrimary;
        }

        var startedUnder = _consensusSession.Generation;
        var attempt = await connection.SendAttemptAsync(CommandCodes.GET_CLUSTER_METADATA_CODE,
            ReadOnlyMemory<byte>.Empty, deadline, deadline, false, token, retryTransient: false,
            context: new PartitionContext(0, 0, _metadataWatermark));
        if (attempt.Error is not null)
        {
            return false;
        }

        ClusterMetadata firstRoster;
        ulong firstCommit;
        UInt128 firstCluster;
        using (var response = attempt.Response!)
        {
            firstRoster = BinaryMapper.MapClusterMetadata(response.Memory.Span);
            firstCommit = RosterCommit(response);
            firstCluster = RosterCluster(response);
        }

        RememberRoster(firstRoster, firstCommit, startedUnder, firstCluster);

        bool claimsSelf;
        VsrConnection? secondLink = null;
        ulong? commitAfterFirst;
        lock (_pollRoutingGate)
        {
            var leaderId = firstRoster.Nodes.FirstOrDefault(node => node.Role == ClusterNodeRole.Leader
                && node.Status == ClusterNodeStatus.Healthy)?.ReplicaId;
            claimsSelf = leaderId is { } id
                && _replicaLinks.TryGetValue(id, out var slot)
                && ReferenceEquals(slot.Connection, connection);
            if (!claimsSelf && ReferenceEquals(_connection, connection) && leaderId is not null
                && _replicaLinks.Count == 0)
            {
                claimsSelf = true;
            }
            commitAfterFirst = _rosterCommit;
            if (claimsSelf)
            {
                secondLink = ReadyReplicaLinks().FirstOrDefault(link => !ReferenceEquals(link, connection));
            }
        }

        if (!claimsSelf)
        {
            if (checkedMetadataPrimary is not null)
            {
                checkedMetadataPrimary[connection] = (false, commitAfterFirst);
            }
            return false;
        }

        if (secondLink is not null)
        {
            var secondStartedUnder = _consensusSession.Generation;
            var secondAttempt = await secondLink.SendAttemptAsync(CommandCodes.GET_CLUSTER_METADATA_CODE,
                ReadOnlyMemory<byte>.Empty, deadline, deadline, false, token, retryTransient: false,
                context: new PartitionContext(0, 0, _metadataWatermark));
            if (secondAttempt.Error is null)
            {
                using var secondResponse = secondAttempt.Response!;
                RememberRoster(BinaryMapper.MapClusterMetadata(secondResponse.Memory.Span),
                    RosterCommit(secondResponse), secondStartedUnder, RosterCluster(secondResponse));
            }
        }

        bool isPrimary;
        ulong? finalCommit;
        lock (_pollRoutingGate)
        {
            isPrimary = ReferenceEquals(MetadataPrimaryLinkLocked(), connection)
                || (ReferenceEquals(_connection, connection) && _replicaLinks.Count == 0);
            finalCommit = _rosterCommit;
        }

        if (checkedMetadataPrimary is not null)
        {
            checkedMetadataPrimary[connection] = (isPrimary, finalCommit);
        }
        return isPrimary;
    }

    private VsrConnection? MetadataPrimaryLinkLocked() =>
        _metadataReplica is { } replica && _replicaLinks.TryGetValue(replica, out var slot) ? slot.Connection : null;

    private static bool IsNamespaceMiss(int status) => status is VsrError.STREAM_ID_NOT_FOUND
        or VsrError.STREAM_NAME_NOT_FOUND or VsrError.TOPIC_ID_NOT_FOUND or VsrError.TOPIC_NAME_NOT_FOUND
        or VsrError.PARTITION_NOT_FOUND;

    private async Task RefreshPartitionRosterAsync(long deadline, CancellationToken token)
    {
        var startedUnder = _consensusSession.Generation;
        using var response = await SendPollControlAsync(CommandCodes.GET_CLUSTER_METADATA_CODE,
            ReadOnlyMemory<byte>.Empty, deadline, token);
        RememberRoster(BinaryMapper.MapClusterMetadata(response.Memory.Span), RosterCommit(response), startedUnder,
            RosterCluster(response));
    }

    private async Task<IMemoryOwner<byte>> SendPollControlAsync(int code, ReadOnlyMemory<byte> payload,
        long deadline, CancellationToken token, bool failFastWhenNoLinks = false)
    {
        var retries = 0;
        while (true)
        {
            foreach (var connection in ReadyReplicaLinksOrThrow(failFastWhenNoLinks))
            {
                var context = new PartitionContext(0, 0, _metadataWatermark);
                var attempt = await connection.SendAttemptAsync(code, payload, deadline, deadline, false, token,
                    retryTransient: false, context: context);
                if (attempt.Error is null)
                {
                    return attempt.Response!;
                }
                if (IsSessionFailure(attempt.Error))
                {
                    ScheduleSessionRecovery(_consensusSession.Generation);
                }
                if (attempt.Error is not IggyInvalidStatusCodeException
                    { StatusCode: VsrError.TRANSIENT_NOT_ACCEPTED or VsrError.NOT_PRIMARY }
                    && !VsrConnection.IsConnectionException(attempt.Error))
                {
                    ExceptionDispatchInfo.Throw(CallerError(attempt.Error));
                }
            }
            var pause = PollRoutingRetryDelay(retries++, Random.Shared.NextDouble());
            if (Environment.TickCount64 + (long)pause.TotalMilliseconds >= deadline)
            {
                throw PollNotAccepted();
            }
            await Task.Delay(pause, token);
        }
    }

    internal static TimeSpan PollRoutingRetryDelay(int retry, double sample)
    {
        var ceiling = Math.Min(PollRoutingRetryMaxIntervalMs, PollRoutingRetryIntervalMs * Math.Pow(2, retry));
        return TimeSpan.FromMilliseconds(ceiling * sample);
    }

    private void ObserveMetadataCommit(ulong commit, ulong dialedUnder)
    {
        lock (_pollRoutingGate)
        {
            if (_consensusSession.LinkGeneration(dialedUnder) is not null)
            {
                _metadataWatermark = Math.Max(_metadataWatermark, commit);
            }
        }
    }

    private void ClearPollSession()
    {
        lock (_pollRoutingGate)
        {
            _partitionRoutes.Clear();
            _partitionCountLookups.Clear();
        }
    }

    private void InvalidateTopicRoutes(Identifier streamId, Identifier topicId)
    {
        lock (_pollRoutingGate)
        {
            var generation = _consensusSession.Generation;
            foreach (var (key, route) in _partitionRoutes.Where(entry => entry.Value.Generation == generation
                && IdentifierKey.Equal(entry.Key.StreamId, streamId)
                && IdentifierKey.Equal(entry.Key.TopicId, topicId)).ToArray())
            {
                _partitionRoutes[key] = route with { Stale = true };
            }
        }
    }

    private bool NeedsRosterRefresh(byte replica)
    {
        lock (_pollRoutingGate)
        {
            return !_replicaLinks.TryGetValue(replica, out var slot) || slot.DialFailed || slot.Attached;
        }
    }

    private void RemoveFetchRoutes(Identifier streamId, Identifier topicId, IEnumerable<uint> partitions)
    {
        lock (_pollRoutingGate)
        {
            HashSet<(uint, ulong)>? histories = null;
            foreach (var id in partitions)
            {
                if (_partitionRoutes.TryGetValue(new PartitionRouteKey(streamId, topicId, id), out var route)
                    && route.Generation == _consensusSession.Generation)
                {
                    (histories ??= []).Add((id, route.Route.Incarnation));
                }
            }
            if (histories is null)
            {
                return;
            }
            var generation = _consensusSession.Generation;
            foreach (var (key, route) in _partitionRoutes.Where(entry => entry.Value.Generation == generation
                && histories.Contains((entry.Key.PartitionId, entry.Value.Route.Incarnation))).ToArray())
            {
                _partitionRoutes[key] = route with { Stale = true };
            }
        }
    }

    /// <summary>
    ///     Whether a cached route was looked up in the current session and is neither stale nor older than the metadata
    ///     that the session saw. The caller holds <see cref="_pollRoutingGate" />.
    /// </summary>
    private bool IsUsable(CachedRoute route) => !route.Stale && route.Route.MetadataOp >= _metadataWatermark
        && route.Generation == _consensusSession.Generation;

    private void RemovePartitionRoute(PartitionRouteKey key, CachedRoute? refusedRoute = null)
    {
        lock (_pollRoutingGate)
        {
            var refused = refusedRoute;
            if (refused is null && !_partitionRoutes.TryGetValue(key, out refused))
            {
                return;
            }
            if (refused.Generation != _consensusSession.Generation)
            {
                return;
            }
            var refusedAt = refusedRoute is null ? 0 : checked(++_routeSequence);
            foreach (var (alias, route) in _partitionRoutes.Where(entry => entry.Key.PartitionId == key.PartitionId
                && entry.Value.Route.Incarnation == refused.Route.Incarnation).ToArray())
            {
                if (refusedRoute is not null && (route.Floor.Version != refused.Route.Version
                    || route.Floor.PrimaryReplica != refused.Route.PrimaryReplica))
                {
                    continue;
                }
                _partitionRoutes[alias] = route with
                {
                    Stale = true,
                    RefusedAt = refusedRoute is null ? route.RefusedAt : refusedAt
                };
            }
        }
    }

    // Typed, raw and replayed calls share this success path, and only the request body carries the new credentials.
    private void RefreshCommittedCredentials(int code, ReadOnlySpan<byte> body, ulong generation)
    {
        if (code == CommandCodes.CHANGE_PASSWORD_CODE)
        {
            var position = 0;
            var user = ReadIdentifier(body, ref position);
            var currentPasswordLength = body[position];
            RefreshRememberedCredentials(user, null, ReadName(body, position + 1 + currentPasswordLength), generation);
        }
        else if (code == CommandCodes.UPDATE_RESOURCE_CODE && body.Length > 0 && body[0] == (byte)OptionsScope.User)
        {
            var position = 1;
            var user = ReadIdentifier(body, ref position);
            var resetCount = body[position++];
            for (var reset = 0; reset < resetCount; reset++)
            {
                position += 1 + body[position];
            }

            if (PatchedUsername(body[position..]) is { } username)
            {
                RefreshRememberedCredentials(user, username, null, generation);
            }
        }

        static string ReadName(ReadOnlySpan<byte> body, int position) =>
            Encoding.UTF8.GetString(body.Slice(position + 1, body[position]));
    }

    /// <summary>The username a user update sets, read from the options block that ends its body.</summary>
    private static string? PatchedUsername(ReadOnlySpan<byte> options)
    {
        var position = 0;
        while (position < options.Length)
        {
            var keyKind = options[position];
            var keyLength = BinaryPrimitives.ReadInt32LittleEndian(options[(position + 1)..]);
            var key = options.Slice(position + 5, keyLength);
            position += 5 + keyLength;
            var valueKind = options[position];
            var valueLength = BinaryPrimitives.ReadInt32LittleEndian(options[(position + 1)..]);
            var value = options.Slice(position + 5, valueLength);
            position += 5 + valueLength;
            if (keyKind == StringKind && valueKind == StringKind && key.SequenceEqual("username"u8))
            {
                return Encoding.UTF8.GetString(value);
            }
        }

        return null;
    }

    private void RefreshRememberedCredentials(Identifier user, string? username, string? password, ulong generation)
    {
        lock (_pollRoutingGate)
        {
            var remembered = _rememberedLogin;
            if (_consensusSession.Ended(generation) is not null || remembered is null
                || !string.IsNullOrEmpty(remembered.PersonalAccessToken)
                || !(user.Kind == IdKind.Numeric ? user.GetUInt32() == _rememberedUserId
                    : user.GetString() == remembered.Username))
            {
                return;
            }

            _rememberedLogin = AutoLoginSettings.For(username ?? remembered.Username, password ?? remembered.Password);
            var configured = _configuredLoginOverride ?? _configuration.AutoLoginSettings;
            if (configured.Enabled && string.IsNullOrEmpty(configured.PersonalAccessToken)
                                   && configured.Username == remembered.Username)
            {
                _configuredLoginOverride = AutoLoginSettings.For(username ?? configured.Username,
                    password ?? configured.Password);
            }
        }
    }

    private static IggyInvalidStatusCodeException PollNotAccepted()
    {
        return VsrError.Exception(VsrError.TRANSIENT_NOT_ACCEPTED, "The primary poll was not admitted.");
    }

    private static IggyInvalidStatusCodeException ReplicaNotAccepted(byte replica)
    {
        return VsrError.Exception(VsrError.TRANSIENT_NOT_ACCEPTED, $"Replica {replica} did not answer before the deadline.");
    }
}
