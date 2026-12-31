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
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.ExceptionServices;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Auth;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Encryption;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Headers;
using Apache.Iggy.Kinds;
using Apache.Iggy.Mappers;
using Apache.Iggy.Messages;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging;
using Partitioning = Apache.Iggy.Kinds.Partitioning;

namespace Apache.Iggy.IggyClient.Implementations;

/// <summary>
///     A TCP client with one logical consensus session and independently managed, multiplexed replica links.
/// </summary>
public sealed partial class TcpMessageStream : IIggyClient, IPartitionFetchClient
{
    private static readonly HashSet<uint> SessionControlCodes =
    [
        CommandCodes.LOGIN_USER_CODE,
        CommandCodes.LOGOUT_USER_CODE,
        CommandCodes.LOGIN_REGISTER_CODE,
        CommandCodes.LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE,
        CommandCodes.LOGIN_REGISTER_WITH_PAT_CODE
    ];

    /// <summary>
    ///     Refused as raw requests: the typed deferred poll and fetch own their deadline, their lease and their cancel.
    /// </summary>
    private static readonly HashSet<uint> DeferredCodes =
    [
        CommandCodes.POLL_MESSAGES_DEFERRED_CODE,
        CommandCodes.CANCEL_DEFERRED_REQUEST_CODE,
        CommandCodes.FETCH_MESSAGES_CODE,
        CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE
    ];

    /// <summary>The first page of a whole list read: ascending id order, in the largest pages.</summary>
    private static readonly NamedPageQuery WholeListQuery
        = new() { Page = new PageQuery { Limit = PageQuery.MAX_LIMIT } };

    private readonly IggyClientConfigurator _configuration;

    // The configurator stays settable after construction, so the endpoint the client was built for is pinned here:
    // a later assignment must not move a live replica link or the dial order.
    private readonly string _baseAddress;
    private readonly MutationLanes _mutations;
    private readonly SemaphoreSlim _connectGate = new(1, 1);
    private readonly CancellationTokenSource _clientLifetime = new();
    private CancellationTokenSource _disconnectCancellation = new();
    private CancellationTokenSource _signInConnectCancellation = new();
    private CancellationTokenSource? _sessionRecoveryCancellation;
    private Task? _sessionRecovery;
    private readonly EventAggregator<ConnectionStateChangedEventArgs> _connectionEvents;
    private CancellationTokenSource? _heartbeatCancellation;
    private readonly ILogger<TcpMessageStream> _logger;
    private readonly SemaphoreSlim _sendingSemaphore;
    private VsrConnection? _connection;
    private string _currentAddress = string.Empty;

    private string _connectedAddress = string.Empty;
    private volatile bool _disposed;
    private bool _isOpen;
    private int _activeConnects;
    private Task? _heartbeatTask;
    private int _stateValue = (int)ConnectionState.Disconnected;

    // Every node the roster named on the last read, kept as dial candidates. A node dies together with its
    // address, and the roster is unreachable exactly when it is needed, so the client has to have remembered it
    // while the connection was still healthy. Written by the leader probe, read by the connect loop.
    private string[] _rosterAddresses = [];

    // The credentials a sign-in succeeded with, so a reconnect - on this node or, after a failover, another one -
    // can re-establish the session instead of leaving every later request unauthenticated. A caller that signs in
    // by hand is otherwise less reconnectable than one that configures auto login, which is a surprising
    // difference between two ways of doing the same thing. Cleared on sign-out and on Dispose. A server-side
    // eviction is not caller intent and leaves them in place.
    private AutoLoginSettings? _rememberedLogin;
    private bool _signInWithdrawn;

    /// <inheritdoc />
    public ConnectionState State => (ConnectionState)Volatile.Read(ref _stateValue);

    internal MutationLanes Mutations => _mutations;

    internal TcpMessageStream(IggyClientConfigurator configuration, ILoggerFactory loggerFactory)
    {
        _configuration = configuration;
        _baseAddress = configuration.BaseAddress;
        _mutations = new MutationLanes(_consensusSession, configuration, SignInRecovery);
        _logger = loggerFactory.CreateLogger<TcpMessageStream>();
        _sendingSemaphore = new SemaphoreSlim(1, 1);
        _connectionEvents = new EventAggregator<ConnectionStateChangedEventArgs>(
            loggerFactory, maxBufferedItems: 1024);
        _connectionEvents.Subscribe(change =>
        {
            _logger.LogInformation("Connection state changed: {PreviousState} -> {CurrentState}",
                change.PreviousState, change.CurrentState);
            return Task.CompletedTask;
        });
    }

    /// <summary>
    ///     Closes the underlying connection and stops the heartbeat. The semaphores are left alone on purpose: a
    ///     heartbeat or request still in flight releases them from its finally block, and a disposed
    ///     <see cref="SemaphoreSlim" /> turns that release into an <see cref="ObjectDisposedException" /> that
    ///     replaces the real error and skips the connection drop. They own no unmanaged handle, so there is
    ///     nothing to leak. The heartbeat token source is kept undisposed for the same reason: the loop and
    ///     <see cref="StartHeartbeat" /> read its token after this method may already have run.
    /// </summary>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _clientLifetime.Cancel();
        CancellationTokenSource disconnectToCancel;
        CancellationTokenSource signInConnectToCancel;
        lock (_pollRoutingGate)
        {
            _isOpen = false;
            disconnectToCancel = SwapDisconnectCancellationLocked();
            signInConnectToCancel = SwapSignInConnectCancellationLocked();
        }
        disconnectToCancel.Cancel();
        signInConnectToCancel.Cancel();
        CancelSessionRecovery();
        StopHeartbeat();
        StopReplicaLinks();
        _mutations.Reset();
        _connection?.Dispose();
        _connection = null;
        ClearPollSession();

        // Nothing can reconnect after this, and the remembered sign-in holds a plain-string password
        // or token.
        lock (_pollRoutingGate)
        {
            _rememberedLogin = null;
            _rememberedUserId = null;
            _configuredLoginOverride = null;
        }

        SetConnectionState(ConnectionState.Disconnected);
        _connectionEvents.Clear();
    }

    internal Task DrainConnectionEventsAsync(CancellationToken token = default) =>
        _connectionEvents.DrainAsync(token);

    /// <inheritdoc />
    public void SubscribeConnectionEvents(Func<ConnectionStateChangedEventArgs, Task> callback)
    {
        _connectionEvents.Subscribe(callback);
    }

    /// <inheritdoc />
    public void UnsubscribeConnectionEvents(Func<ConnectionStateChangedEventArgs, Task> callback)
    {
        _connectionEvents.Unsubscribe(callback);
    }

    /// <inheritdoc />
    public IMessageEncryptor? MessageEncryptor => _configuration.MessageEncryptor;

    /// <inheritdoc />
    public string GetCurrentAddress()
    {
        return _currentAddress;
    }

    /// <inheritdoc />
    public async Task<StreamResponse?> CreateStreamAsync(string name, StreamOptions? options = null,
        CancellationToken token = default)
    {
        var message = TcpContracts.CreateStream(name, options?.ToDictionary());
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.CREATE_STREAM_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            throw new InvalidResponseException("Received empty response while trying to create stream.");
        }

        return BinaryMapper.MapStream(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task<StreamResponse?> GetStreamByIdAsync(Identifier streamId, CancellationToken token = default)
    {
        var message = TcpMessageStreamHelpers.GetBytesFromIdentifier(streamId);
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_STREAM_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapStream(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<StreamResponse>> GetStreamsAsync(CancellationToken token = default)
    {
        return ReadWholeListAsync(CommandCodes.GET_STREAMS_CODE, [], BinaryMapper.MapToStream, token);
    }

    /// <inheritdoc />
    public Task<Page<StreamResponse>> GetStreamsPageAsync(NamedPageQuery query, CancellationToken token = default)
    {
        return ReadPageAsync(CommandCodes.GET_STREAMS_CODE, [], query, BinaryMapper.MapToStream, token);
    }

    /// <inheritdoc />
    public async Task UpdateStreamAsync(Identifier streamId, StreamUpdate update, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(update);
        var message = TcpContracts.UpdateStream(streamId, update.ToPatch());
        await SendAckAsync(CommandCodes.UPDATE_RESOURCE_CODE, message, token);
    }

    /// <inheritdoc />
    public async Task DeleteStreamAsync(Identifier streamId, CancellationToken token = default)
    {
        var message = TcpMessageStreamHelpers.GetBytesFromIdentifier(streamId);
        await SendAckAsync(CommandCodes.DELETE_STREAM_CODE, message, token);
        _groupState.InvalidateTopicDiscovery(clearFloors: true);
        _groupState.InvalidateAssignments(streamId);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<TopicResponse>> GetTopicsAsync(Identifier streamId,
        CancellationToken token = default)
    {
        return ReadWholeListAsync(CommandCodes.GET_TOPICS_CODE, [streamId], BinaryMapper.MapToTopic, token);
    }

    /// <inheritdoc />
    public Task<Page<TopicResponse>> GetTopicsPageAsync(Identifier streamId, NamedPageQuery query,
        CancellationToken token = default)
    {
        return ReadPageAsync(CommandCodes.GET_TOPICS_CODE, [streamId], query, BinaryMapper.MapToTopic, token);
    }

    /// <inheritdoc />
    public async Task<TopicResponse?> GetTopicByIdAsync(Identifier streamId, Identifier topicId,
        CancellationToken token = default)
    {
        var message = TcpContracts.GetTopicById(streamId, topicId);
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_TOPIC_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapTopic(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task<TopicResponse?> CreateTopicAsync(Identifier streamId, string name, uint partitionsCount,
        TopicOptions? options = null, CancellationToken token = default)
    {
        var message = TcpContracts.CreateTopic(streamId, name, partitionsCount,
            (options ?? new TopicOptions()).ToDictionary());

        using IMemoryOwner<byte> responseBuffer = await SendWithResponseAsync(CommandCodes.CREATE_TOPIC_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapTopic(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task UpdateTopicAsync(Identifier streamId, Identifier topicId, TopicUpdate update,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(update);
        var message = TcpContracts.UpdateTopic(streamId, topicId, update.ToPatch());
        await SendAckAsync(CommandCodes.UPDATE_RESOURCE_CODE, message, token);
    }

    /// <inheritdoc />
    public async Task DeleteTopicAsync(Identifier streamId, Identifier topicId, CancellationToken token = default)
    {
        var message = TcpContracts.DeleteTopic(streamId, topicId);
        await SendAckAsync(CommandCodes.DELETE_TOPIC_CODE, message, token);
        _groupState.InvalidateTopicDiscovery(clearFloors: true);
        _groupState.InvalidateAssignments(streamId, topicId);
    }

    /// <inheritdoc />
    public Task<SendMessagesResponse> SendMessagesAsync(Identifier streamId, Identifier topicId,
        Partitioning partitioning, IList<Message> messages, CancellationToken token = default)
    {
        if (NeedsClientSidePartitioning(partitioning))
        {
            return SendMessagesResolvedAsync(streamId, topicId, partitioning, messages, token);
        }

        var generation = _consensusSession.Generation;
        return SendMessagesCoreAsync(streamId, topicId, partitioning, AsSpan(messages), token, startedUnder: generation);
    }

    /// <inheritdoc />
    public Task<SendMessagesResponse> SendMessagesAsync(Identifier streamId, Identifier topicId,
        Partitioning partitioning, Message message, CancellationToken token = default)
    {
        if (NeedsClientSidePartitioning(partitioning))
        {
            return SendMessagesResolvedAsync(streamId, topicId, partitioning, [message], token);
        }

        ReadOnlySpan<Message> span = [message];
        return SendMessagesCoreAsync(streamId, topicId, partitioning, span, token,
            startedUnder: _consensusSession.Generation);
    }

    /// <inheritdoc />
    public async Task<PolledMessages> PollMessagesAsync(Identifier streamId, Identifier topicId, uint partitionId,
        Consumer consumer, PollingStrategy strategy, PollOptions options, CancellationToken token = default)
    {
        using var rental = await PollMessagesRentedAsync(streamId, topicId, partitionId, consumer, strategy, options,
            token);
        return BinaryMapper.MaterializeMessages(rental);
    }

    /// <inheritdoc />
    public Task<PolledMessagesRental> PollMessagesRentedAsync(Identifier streamId, Identifier topicId,
        uint partitionId, Consumer consumer, PollingStrategy strategy, PollOptions options,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.ValidatePoll(partitionId, strategy);
        return PollRentedAsync(streamId, topicId, partitionId, consumer, _ => strategy, options.Count,
            options.Commit.Mode == CommitMode.OnRead, options.Wire, token);
    }

    /// <inheritdoc />
    public async Task<PolledMessages> PollMessagesAsync(Identifier streamId, Identifier topicId, uint? partitionId,
        Consumer consumer,
        PollingStrategy pollingStrategy, uint count, bool autoCommit, CancellationToken token = default)
    {
        using var rental = await PollMessagesRentedAsync(streamId, topicId, partitionId, consumer, pollingStrategy,
            count, autoCommit, token);
        return BinaryMapper.MaterializeMessages(rental);
    }

    /// <inheritdoc />
    public Task<PolledMessagesRental> PollMessagesRentedAsync(Identifier streamId, Identifier topicId,
        uint? partitionId,
        Consumer consumer,
        PollingStrategy pollingStrategy, uint count, bool autoCommit, CancellationToken token = default)
    {
        return PollMessagesRentedAsync(streamId, topicId, partitionId, consumer, _ => pollingStrategy, count,
            autoCommit, token);
    }

    /// <inheritdoc />
    public async Task<PolledMessages> PollMessagesAsync(Identifier streamId, Identifier topicId, uint? partitionId,
        Consumer consumer, Func<uint, PollingStrategy> pollingStrategyFor, uint count, bool autoCommit,
        CancellationToken token = default)
    {
        using var rental = await PollMessagesRentedAsync(streamId, topicId, partitionId, consumer, pollingStrategyFor,
            count, autoCommit, token);
        return BinaryMapper.MaterializeMessages(rental);
    }

    /// <inheritdoc />
    public Task<PolledMessagesRental> PollMessagesRentedAsync(Identifier streamId, Identifier topicId,
        uint? partitionId, Consumer consumer, Func<uint, PollingStrategy> pollingStrategyFor, uint count,
        bool autoCommit, CancellationToken token = default)
    {
        return PollRentedAsync(streamId, topicId, partitionId, consumer, pollingStrategyFor, count, autoCommit, null,
            token);
    }

    internal async Task<PolledMessages> PollMessagesAsync(Identifier streamId, Identifier topicId, uint? partitionId,
        Consumer consumer, PollingStrategy pollingStrategy, uint count, bool autoCommit, DeferredPollOptions options,
        CancellationToken token = default)
    {
        using var rental = await PollMessagesRentedAsync(streamId, topicId, partitionId, consumer, pollingStrategy,
            count, autoCommit, options, token);
        return BinaryMapper.MaterializeMessages(rental);
    }

    internal Task<PolledMessagesRental> PollMessagesRentedAsync(Identifier streamId, Identifier topicId,
        uint? partitionId, Consumer consumer, PollingStrategy pollingStrategy, uint count, bool autoCommit,
        DeferredPollOptions options, CancellationToken token = default)
    {
        return PollMessagesRentedAsync(streamId, topicId, partitionId, consumer, _ => pollingStrategy, count,
            autoCommit, options, token);
    }

    internal async Task<PolledMessages> PollMessagesAsync(Identifier streamId, Identifier topicId, uint? partitionId,
        Consumer consumer, Func<uint, PollingStrategy> pollingStrategyFor, uint count, bool autoCommit,
        DeferredPollOptions options, CancellationToken token = default)
    {
        using var rental = await PollMessagesRentedAsync(streamId, topicId, partitionId, consumer, pollingStrategyFor,
            count, autoCommit, options, token);
        return BinaryMapper.MaterializeMessages(rental);
    }

    internal Task<PolledMessagesRental> PollMessagesRentedAsync(Identifier streamId, Identifier topicId,
        uint? partitionId, Consumer consumer, Func<uint, PollingStrategy> pollingStrategyFor, uint count,
        bool autoCommit, DeferredPollOptions options, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate(count);
        return PollRentedAsync(streamId, topicId, partitionId, consumer, pollingStrategyFor, count, autoCommit,
            options, token);
    }

    internal async Task<FetchedMessages> FetchMessagesAsync(Identifier streamId, Identifier topicId,
        IReadOnlyList<(uint PartitionId, PollingStrategy Strategy)> targets, Consumer consumer, uint count,
        bool autoCommit, DeferredPollOptions options, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(targets);
        ArgumentNullException.ThrowIfNull(options);
        options.ValidateFetch(count);
        if (targets.Count is 0 or > TcpContracts.MAX_PARTITIONS_PER_REQUEST)
        {
            throw VsrError.Exception(VsrError.INVALID_COMMAND,
                $"A fetch names 1 to {TcpContracts.MAX_PARTITIONS_PER_REQUEST} partitions, got {targets.Count}.");
        }

        if (targets.DistinctBy(target => target.PartitionId).Count() != targets.Count)
        {
            throw VsrError.Exception(VsrError.INVALID_COMMAND, "A fetch names each partition once.");
        }

        if (targets.Any(target => target.Strategy.Kind is not (MessagePolling.Offset or MessagePolling.Next)))
        {
            throw VsrError.Exception(VsrError.INVALID_COMMAND, "A fetch starts each partition at Offset or Next.");
        }

        ThrowIfAutoCommitWithEncryptor(autoCommit);
        return await FetchMessagesCoreAsync(streamId, topicId, targets, consumer, count, autoCommit, options, token,
            _consensusSession.Generation);
    }

    internal async Task<IReadOnlyList<IReadOnlyList<uint>>> ReadinessGroupsAsync(Identifier streamId,
        Identifier topicId, IReadOnlyList<uint> partitions, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(partitions);
        return await ReadinessGroupsAsync(streamId, topicId, partitions, partition => partition,
            Environment.TickCount64 + VsrRequestTimeoutMs, token);
    }

    Task<FetchedMessages> IPartitionFetchClient.FetchMessagesAsync(Identifier streamId, Identifier topicId,
        IReadOnlyList<(uint PartitionId, PollingStrategy Strategy)> targets, Consumer consumer, uint count,
        bool autoCommit, DeferredPollOptions options, CancellationToken token)
    {
        return FetchMessagesAsync(streamId, topicId, targets, consumer, count, autoCommit, options, token);
    }

    Task<IReadOnlyList<IReadOnlyList<uint>>> IPartitionFetchClient.ReadinessGroupsAsync(Identifier streamId,
        Identifier topicId, IReadOnlyList<uint> partitions, CancellationToken token)
    {
        return ReadinessGroupsAsync(streamId, topicId, partitions, token);
    }

    ulong IPartitionFetchClient.DestinationsGeneration(Identifier streamId, Identifier topicId)
    {
        return _configuration.ClientRack is null ? 0 : _racks.DestinationsGeneration(new TopicKey(streamId, topicId));
    }

    private Task<PolledMessagesRental> PollRentedAsync(Identifier streamId, Identifier topicId, uint? partitionId,
        Consumer consumer, Func<uint, PollingStrategy> pollingStrategyFor, uint count, bool autoCommit,
        DeferredPollOptions? options, CancellationToken token)
    {
        var generation = _consensusSession.Generation;
        ThrowIfAutoCommitWithEncryptor(autoCommit);

        // The broker routes explicit partitions only, so a group poll picks one of the member's assigned
        // partitions client-side. A deferred one would wait on a single partition while others hold messages, so a
        // member fetches its partitions instead.
        if (consumer.Type == ConsumerType.ConsumerGroup && partitionId is null)
        {
            return options is null
                ? PollGroupMessagesRentedAsync(streamId, topicId, consumer, pollingStrategyFor, count, autoCommit,
                    token, generation)
                : Task.FromException<PolledMessagesRental>(VsrError.Exception(VsrError.INVALID_COMMAND,
                    "A deferred consumer group poll needs a partition. Fetch the member's partitions with " +
                    "FetchMessagesAsync, one fetch per readiness group."));
        }

        var strategy = pollingStrategyFor(partitionId ?? 0);
        if (partitionId is { } partition)
        {
            strategy.ValidatePartition(partition);
        }

        return PollPartitionMessagesRentedAsync(streamId, topicId, partitionId, consumer, strategy, count,
            autoCommit, token, generation, options);
    }

    /// <inheritdoc />
    public async Task StoreOffsetAsync(Consumer consumer, Identifier streamId, Identifier topicId, ulong offset,
        uint? partitionId, CancellationToken token = default)
    {
        var message = TcpContracts.UpdateOffset(streamId, topicId, consumer, offset, partitionId);
        using var response = await SendWithResponseAsync(CommandCodes.STORE_CONSUMER_OFFSET_CODE, message, token: token);
    }

    /// <inheritdoc />
    public async Task StoreOffsetAsync(Consumer consumer, Identifier streamId, Identifier topicId, ulong offset,
        uint partitionId, PartitionContext context, CancellationToken token = default)
    {
        var message = TcpContracts.UpdateOffset(streamId, topicId, consumer, offset, partitionId);
        using var response = await SendWithResponseAsync(CommandCodes.STORE_CONSUMER_OFFSET_CODE, message,
            token: token, capturedContext: context);
    }

    /// <inheritdoc />
    public Task StoreConsumerPositionAsync(Consumer consumer, Identifier streamId, Identifier topicId,
        Checkpoint checkpoint, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);
        return StoreOffsetAsync(consumer, streamId, topicId, checkpoint.Offset, checkpoint.PartitionId,
            checkpoint.Context, token);
    }

    /// <inheritdoc />
    public async Task<OffsetResponse?> GetOffsetAsync(Consumer consumer, Identifier streamId, Identifier topicId,
        uint? partitionId, CancellationToken token = default)
    {
        var message = TcpContracts.GetOffset(streamId, topicId, consumer, partitionId ?? 0);
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_CONSUMER_OFFSET_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapOffsets(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task DeleteOffsetAsync(Consumer consumer, Identifier streamId, Identifier topicId, uint? partitionId,
        CancellationToken token = default)
    {
        var message = TcpContracts.DeleteOffset(streamId, topicId, consumer, partitionId);
        using var response = await SendWithResponseAsync(CommandCodes.DELETE_CONSUMER_OFFSET_CODE, message, token: token);
    }

    /// <inheritdoc />
    public async Task DeleteOffsetAsync(Consumer consumer, Identifier streamId, Identifier topicId, uint partitionId,
        PartitionContext context, CancellationToken token = default)
    {
        var message = TcpContracts.DeleteOffset(streamId, topicId, consumer, partitionId);
        using var response = await SendWithResponseAsync(CommandCodes.DELETE_CONSUMER_OFFSET_CODE, message,
            token: token, capturedContext: context);
    }

    /// <inheritdoc />
    public Task DeleteConsumerPositionAsync(Consumer consumer, Identifier streamId, Identifier topicId,
        Checkpoint checkpoint, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);
        return DeleteOffsetAsync(consumer, streamId, topicId, checkpoint.PartitionId, checkpoint.Context, token);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<ConsumerGroupResponse>> GetConsumerGroupsAsync(Identifier streamId,
        Identifier topicId,
        CancellationToken token = default)
    {
        return ReadWholeListAsync(CommandCodes.GET_CONSUMER_GROUPS_CODE, [streamId, topicId],
            BinaryMapper.MapToConsumerGroup, token);
    }

    /// <inheritdoc />
    public Task<Page<ConsumerGroupResponse>> GetConsumerGroupsPageAsync(Identifier streamId, Identifier topicId,
        NamedPageQuery query, CancellationToken token = default)
    {
        return ReadPageAsync(CommandCodes.GET_CONSUMER_GROUPS_CODE, [streamId, topicId], query,
            BinaryMapper.MapToConsumerGroup, token);
    }

    /// <inheritdoc />
    public async Task<ConsumerGroupResponse?> GetConsumerGroupByIdAsync(Identifier streamId, Identifier topicId,
        Identifier groupId, CancellationToken token = default)
    {
        var message = TcpContracts.GetGroup(streamId, topicId, groupId);
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_CONSUMER_GROUP_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapConsumerGroup(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task<ConsumerGroupResponse?> CreateConsumerGroupAsync(Identifier streamId, Identifier topicId,
        string name, CancellationToken token = default)
    {
        var message = TcpContracts.CreateGroup(streamId, topicId, name);
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.CREATE_CONSUMER_GROUP_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapConsumerGroup(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task DeleteConsumerGroupAsync(Identifier streamId, Identifier topicId, Identifier groupId,
        CancellationToken token = default)
    {
        var message = TcpContracts.DeleteGroup(streamId, topicId, groupId);
        await SendAckAsync(CommandCodes.DELETE_CONSUMER_GROUP_CODE, message, token);
        _groupState.DeregisterGroup(new GroupKey(streamId, topicId, groupId));
    }

    /// <inheritdoc />
    public async Task JoinConsumerGroupAsync(Identifier streamId, Identifier topicId, Identifier groupId,
        CancellationToken token = default)
    {
        var message = TcpContracts.JoinGroup(streamId, topicId, groupId);
        await SendAckAsync(CommandCodes.JOIN_CONSUMER_GROUP_CODE, message, token);

        // A join rebalances the group, so whatever this client holds for it is a generation behind and every
        // poll under it would be fenced until the first re-sync.
        _groupState.InvalidateAssignment(new GroupKey(streamId, topicId, groupId));
    }

    /// <inheritdoc />
    public async Task LeaveConsumerGroupAsync(Identifier streamId, Identifier topicId, Identifier groupId,
        CancellationToken token = default)
    {
        var message = TcpContracts.LeaveGroup(streamId, topicId, groupId);
        await SendAckAsync(CommandCodes.LEAVE_CONSUMER_GROUP_CODE, message, token);
        _groupState.DeregisterGroup(new GroupKey(streamId, topicId, groupId));
    }

    /// <inheritdoc />
    public async Task DeletePartitionsAsync(Identifier streamId, Identifier topicId, uint partitionsCount,
        CancellationToken token = default)
    {
        var message = TcpContracts.DeletePartitions(streamId, topicId, partitionsCount);
        await SendAckAsync(CommandCodes.DELETE_PARTITIONS_CODE, message, token);
        _groupState.InvalidateTopicDiscovery();
    }

    /// <inheritdoc />
    public async Task CreatePartitionsAsync(Identifier streamId, Identifier topicId, uint partitionsCount,
        CancellationToken token = default)
    {
        var message = TcpContracts.CreatePartitions(streamId, topicId, partitionsCount);
        await SendAckAsync(CommandCodes.CREATE_PARTITIONS_CODE, message, token);
        _groupState.InvalidateTopicDiscovery();
    }

    /// <inheritdoc />
    public Task<Page<PartitionResponse>> GetPartitionsPageAsync(Identifier streamId, Identifier topicId,
        PageQuery query, CancellationToken token = default)
    {
        return ReadPageAsync(CommandCodes.GET_PARTITIONS_CODE, [streamId, topicId],
            new NamedPageQuery { Page = query }, BinaryMapper.MapToPartition, token);
    }

    /// <inheritdoc />
    public async Task DeleteSegmentsAsync(Identifier streamId, Identifier topicId, uint partitionId,
        uint segmentsCount, CancellationToken token = default)
    {
        var message = TcpContracts.DeleteSegments(streamId, topicId, partitionId, segmentsCount);
        await SendAckAsync(CommandCodes.DELETE_SEGMENTS_CODE, message, token);
    }

    /// <inheritdoc />
    public async Task<ClientResponse?> GetMeAsync(CancellationToken token = default)
    {
        var message = Array.Empty<byte>();
        using IMemoryOwner<byte> responseBuffer = await SendWithResponseAsync(CommandCodes.GET_ME_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapClient(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task<StatsResponse?> GetStatsAsync(CancellationToken token = default)
    {
        var message = Array.Empty<byte>();
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_STATS_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapStats(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<OptionSpec>> DescribeOptionsAsync(OptionsScope scope,
        CancellationToken token = default)
    {
        var message = new[] { (byte)scope };
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.DESCRIBE_OPTIONS_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return [];
        }

        return BinaryMapper.MapOptionSpecs(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task<ClusterMetadata?> GetClusterMetadataAsync(CancellationToken token = default)
    {
        var startedUnder = _consensusSession.Generation;
        var message = Array.Empty<byte>();
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_CLUSTER_METADATA_CODE, message, token: token,
                startedUnder: startedUnder);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        var metadata = BinaryMapper.MapClusterMetadata(responseBuffer.Memory.Span);
        RememberRoster(metadata, RosterCommit(responseBuffer), startedUnder, RosterCluster(responseBuffer));
        return metadata;
    }

    /// <inheritdoc />
    public async Task<ClusterIdentity> GetClusterIdentityAsync(CancellationToken token = default)
    {
        var message = Array.Empty<byte>();
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_CLUSTER_IDENTITY_CODE, message, token: token);

        return BinaryMapper.MapClusterIdentity(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task RetireGeoOriginAsync(string origin, CancellationToken token = default)
    {
        var message = TcpContracts.RetireGeoOrigin(origin);
        await SendAckAsync(CommandCodes.RETIRE_GEO_ORIGIN_CODE, message, token);
    }

    /// <inheritdoc />
    public async Task<MetadataChanges> GetMetadataChangesAsync(MetadataChangesQuery query,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        query.Validate();
        var message = TcpContracts.GetMetadataChanges(query);
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_METADATA_CHANGES_CODE, message, token: token);

        return BinaryMapper.MapMetadataChanges(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task PingAsync(CancellationToken token = default)
    {
        var message = Array.Empty<byte>();
        await SendAckAsync(CommandCodes.PING_CODE, message, token);

        await RefreshGroupAssignmentsAsync(token);
    }

    /// <inheritdoc />
    public async Task<byte[]> GetSnapshotAsync(SnapshotCompression compression,
        IList<SystemSnapshotType> snapshotTypes, CancellationToken token = default)
    {
        var message = TcpContracts.GetSnapshot(compression, snapshotTypes);
        using IMemoryOwner<byte> result = await SendWithResponseAsync(CommandCodes.GET_SNAPSHOT_CODE, message, token: token);

        return result.Memory.Span.ToArray();
    }

    /// <inheritdoc />
    public async Task<byte[]> SendBinaryRequestAsync(uint code, byte[] payload, CancellationToken token = default)
    {
        if (SessionControlCodes.Contains(code) || DeferredCodes.Contains(code))
        {
            throw VsrError.Exception(VsrError.INVALID_COMMAND,
                $"Command {code} cannot be sent as a raw binary request.");
        }

        using IMemoryOwner<byte> result = await SendWithResponseAsync((int)code, payload, token: token);

        return result.Memory.Length == 0 ? [] : result.Memory.Span.ToArray();
    }

    /// <inheritdoc />
    public async Task<byte[]> SendBinaryRequestToReplicaAsync(uint code, byte[] payload, byte replicaId,
        CancellationToken token = default)
    {
        if (SessionControlCodes.Contains(code) || DeferredCodes.Contains(code) || code == CommandCodes.POLL_MESSAGES_CODE
            || code == CommandCodes.GET_CONSUMER_OFFSET_CODE
            || VsrOperations.ForCode((int)code) != VsrOperation.NonReplicated)
        {
            throw VsrError.Exception(VsrError.INVALID_COMMAND,
                $"Command {code} cannot be sent to a chosen replica.");
        }

        using IMemoryOwner<byte> result = await RunClientOperationAsync((int)code, payload, null, null, token,
            replica: replicaId);

        return result.Memory.Length == 0 ? [] : result.Memory.Span.ToArray();
    }

    /// <inheritdoc />
    public Task ConnectAsync(CancellationToken token = default)
    {
        if (_configuration.ReconnectionSettings.Enabled && !_configuration.AutoLoginSettings.Enabled)
        {
            _logger.LogWarning(
                "Reconnection is enabled without auto login: a lost session can only be restored once the client has signed in at least once");
        }

        return ConnectAsync(true, token);
    }

    /// <inheritdoc />
    public Task DisconnectAsync()
    {
        ulong disconnectOwner;
        CancellationTokenSource disconnectToCancel;
        CancellationTokenSource signInConnectToCancel;
        CancellationTokenSource? recoveryToCancel;
        lock (_pollRoutingGate)
        {
            _isOpen = false;
            disconnectOwner = _consensusSession.BeginDisconnect();
            disconnectToCancel = SwapDisconnectCancellationLocked();
            signInConnectToCancel = SwapSignInConnectCancellationLocked();
            recoveryToCancel = _sessionRecoveryCancellation;
        }
        disconnectToCancel.Cancel();
        signInConnectToCancel.Cancel();
        recoveryToCancel?.Cancel();

        return ResetConsensusSessionAsync(stops: true, owner: disconnectOwner, interrupt: true).AsTask();
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<ClientResponse>> GetClientsAsync(CancellationToken token = default)
    {
        var message = Array.Empty<byte>();
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_CLIENTS_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return [];
        }

        return BinaryMapper.MapClients(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task<ClientResponse?> GetClientByIdAsync(uint clientId, CancellationToken token = default)
    {
        var message = TcpContracts.GetClient(clientId);
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_CLIENT_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapClient(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task<UserResponse?> GetUserAsync(Identifier userId, CancellationToken token = default)
    {
        var message = TcpContracts.GetUser(userId);
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_USER_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapUser(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<UserResponse>> GetUsersAsync(CancellationToken token = default)
    {
        return ReadWholeListAsync(CommandCodes.GET_USERS_CODE, [], BinaryMapper.MapToUserResponse, token);
    }

    /// <inheritdoc />
    public Task<Page<UserResponse>> GetUsersPageAsync(NamedPageQuery query, CancellationToken token = default)
    {
        return ReadPageAsync(CommandCodes.GET_USERS_CODE, [], query, BinaryMapper.MapToUserResponse, token);
    }

    /// <inheritdoc />
    public async Task<UserResponse?> CreateUserAsync(string userName, string password, UserStatus status,
        Permissions? permissions = null, UserOptions? options = null, CancellationToken token = default)
    {
        var message = TcpContracts.CreateUser(userName, password, status, permissions, options?.ToDictionary());
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.CREATE_USER_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapUser(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task DeleteUserAsync(Identifier userId, CancellationToken token = default)
    {
        var message = TcpContracts.DeleteUser(userId);
        await SendAckAsync(CommandCodes.DELETE_USER_CODE, message, token);
    }

    /// <inheritdoc />
    public async Task UpdateUserAsync(Identifier userId, UserUpdate update, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(update);
        var message = TcpContracts.UpdateUser(userId, update.ToPatch());
        await SendAckAsync(CommandCodes.UPDATE_RESOURCE_CODE, message, token);
    }

    /// <inheritdoc />
    public async Task UpdatePermissionsAsync(Identifier userId, Permissions? permissions = null,
        CancellationToken token = default)
    {
        var message = TcpContracts.UpdatePermissions(userId, permissions);
        await SendAckAsync(CommandCodes.UPDATE_PERMISSIONS_CODE, message, token);
    }

    /// <inheritdoc />
    public async Task ChangePasswordAsync(Identifier userId, string currentPassword, string newPassword,
        CancellationToken token = default)
    {
        var message = TcpContracts.ChangePassword(userId, currentPassword, newPassword);
        await SendAckAsync(CommandCodes.CHANGE_PASSWORD_CODE, message, token);
    }

    /// <inheritdoc />
    public Task<AuthResponse?> LoginUserAsync(string userName, string password, CancellationToken token = default)
    {
        return LoginRegisterAsync(new AutoLoginSettings { Enabled = true, Username = userName, Password = password },
            false, token);
    }

    /// <inheritdoc />
    public async Task LogoutUserAsync(CancellationToken token = default)
    {
        var (owner, _, _) = BeginExplicitSignIn();
        var acquired = false;
        try
        {
            await _connectGate.WaitAsync(token);
            acquired = true;
            EnsureSignInOwner(owner);
            await LogoutCoreAsync(token, owner);
        }
        finally
        {
            await ResetConsensusSessionAsync(owner: owner);
            if (acquired)
            {
                _connectGate.Release();
            }
        }
    }

    private async Task LogoutCoreAsync(CancellationToken token, ulong owner)
    {
        var identity = _consensusSession.BindSnapshot();
        var sent = false;
        try
        {
            using var response = await SendSessionControlAsync(CommandCodes.LOGOUT_USER_CODE,
                ReadOnlyMemory<byte>.Empty, token, owner, onSending: () => sent = true);
        }
        finally
        {
            if (sent && identity is { } loggedOut)
            {
                await ResetConsensusSessionByIdentityAsync(loggedOut.ClientId, loggedOut.Session, continues: true);
            }
            else
            {
                await ResetConsensusSessionAsync(owner: owner, continues: true);
            }
        }
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<PersonalAccessTokenResponse>> GetPersonalAccessTokensAsync(
        CancellationToken token = default)
    {
        var message = Array.Empty<byte>();
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.GET_PERSONAL_ACCESS_TOKENS_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return [];
        }

        return BinaryMapper.MapPersonalAccessTokens(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task<RawPersonalAccessToken?> CreatePersonalAccessTokenAsync(string name, TimeSpan? expiry = null,
        CancellationToken token = default)
    {
        var message = TcpContracts.CreatePersonalAccessToken(name, DurationHelpers.ToDuration(expiry));
        using IMemoryOwner<byte> responseBuffer
            = await SendWithResponseAsync(CommandCodes.CREATE_PERSONAL_ACCESS_TOKEN_CODE, message, token: token);

        if (responseBuffer.Memory.Length == 0)
        {
            return null;
        }

        return BinaryMapper.MapRawPersonalAccessToken(responseBuffer.Memory.Span);
    }

    /// <inheritdoc />
    public async Task DeletePersonalAccessTokenAsync(string name, CancellationToken token = default)
    {
        var message = TcpContracts.DeletePersonalRequestToken(name);
        await SendAckAsync(CommandCodes.DELETE_PERSONAL_ACCESS_TOKEN_CODE, message, token);
    }

    /// <inheritdoc />
    public Task<AuthResponse?> LoginWithPersonalAccessTokenAsync(string token, CancellationToken ct = default)
    {
        return LoginRegisterAsync(new AutoLoginSettings { Enabled = true, PersonalAccessToken = token }, true, ct);
    }

    private async Task ConnectAsync(bool autoLogin, CancellationToken token)
    {
        SignInOwner owner;
        CancellationToken disconnectToken;
        bool continues;
        lock (_pollRoutingGate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            owner = new SignInOwner(_consensusSession.Generation);
            disconnectToken = _disconnectCancellation.Token;
            continues = RecoveryActive;
            _activeConnects++;
        }

        using var queueCancellation = CancellationTokenSource.CreateLinkedTokenSource(token, _clientLifetime.Token,
            disconnectToken);
        var acquired = false;
        CancellationToken signInConnectToken = default;
        try
        {
            await _connectGate.WaitAsync(queueCancellation.Token);
            acquired = true;
            lock (_pollRoutingGate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                queueCancellation.Token.ThrowIfCancellationRequested();
                if (ReadyReplicaLinks().Length > 0)
                {
                    _isOpen = true;
                    return;
                }
                EnsureSignInOwner(owner.Generation);
                signInConnectToken = _signInConnectCancellation.Token;
            }
            using var dialCancellation = CancellationTokenSource.CreateLinkedTokenSource(
                queueCancellation.Token, signInConnectToken);
            var linkedToken = dialCancellation.Token;
            StopReplicaLinks();
            SetConnectionState(ConnectionState.Connecting);
            await TryEstablishConnectionAsync(autoLogin, linkedToken, owner, continues: continues);
            if (_disposed)
            {
                await DropConnectionAsync();
                throw new ObjectDisposedException(nameof(TcpMessageStream));
            }
            CancellationTokenSource? recoveryToCancel = null;
            lock (_pollRoutingGate)
            {
                if (!_disposed && !disconnectToken.IsCancellationRequested && !signInConnectToken.IsCancellationRequested)
                {
                    _isOpen = true;
                    if (continues && _consensusSession.IsBound
                        && _pendingRecoveryGeneration != _consensusSession.Generation)
                    {
                        recoveryToCancel = _sessionRecoveryCancellation;
                    }
                }
            }
            recoveryToCancel?.Cancel();
            StartHeartbeat();
        }
        catch (Exception) when ((disconnectToken.IsCancellationRequested || signInConnectToken.IsCancellationRequested)
            && !token.IsCancellationRequested && !_disposed)
        {
            if (_consensusSession.Ended(owner.Generation) is { } ended)
            {
                ExceptionDispatchInfo.Throw(ended);
            }
            throw new NotConnectedException();
        }
        catch (Exception) when (_disposed && !token.IsCancellationRequested)
        {
            throw new ObjectDisposedException(nameof(TcpMessageStream));
        }
        finally
        {
            if (acquired)
            {
                _connectGate.Release();
            }
            lock (_pollRoutingGate)
            {
                _activeConnects--;
            }
        }
    }

    private CancellationTokenSource SwapDisconnectCancellationLocked()
    {
        var previous = _disconnectCancellation;
        _disconnectCancellation = new CancellationTokenSource();
        return previous;
    }

    private CancellationTokenSource SwapSignInConnectCancellationLocked()
    {
        var previous = _signInConnectCancellation;
        _signInConnectCancellation = new CancellationTokenSource();
        return previous;
    }

    private void StartHeartbeat()
    {
        lock (_pollRoutingGate)
        {
            if (_disposed || !_consensusSession.IsBound || _heartbeatTask is { IsCompleted: false })
            {
                return;
            }
            _heartbeatCancellation = new CancellationTokenSource();
            _heartbeatTask = RunHeartbeatAsync(_configuration.HeartbeatInterval, _heartbeatCancellation.Token);
        }
    }

    private void StopHeartbeat()
    {
        CancellationTokenSource? cancellation;
        lock (_pollRoutingGate)
        {
            cancellation = _heartbeatCancellation;
            _heartbeatCancellation = null;
            _heartbeatTask = null;
        }
        cancellation?.Cancel();
    }

    private async Task RunHeartbeatAsync(TimeSpan interval, CancellationToken token)
    {
        // The group refresh of a tick gets one tick in all, so a coordinator that does not answer delays the next
        // link restart by one tick, whatever the number of groups.
        var refreshBudgetMs = (long)Math.Min(VsrRequestTimeoutMs, interval.TotalMilliseconds);
        try
        {
            using var timer = new PeriodicTimer(interval);
            while (await timer.WaitForNextTickAsync(token))
            {
                RestartExhaustedReplicaLinks();
                PingReadyReplicas();
                // A disconnected client has no link a group sync could use, so the sync would only wait out its
                // timeout.
                if (State == ConnectionState.Authenticated)
                {
                    await RefreshGroupAssignmentsAsync(token, Environment.TickCount64 + refreshBudgetMs);
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (Exception error)
        {
            _logger.LogError(error, "Heartbeat stopped");
        }
    }

    /// <summary>
    ///     Polls one partition, deferred when <paramref name="deferred" /> is given. A deferred poll ends at its own
    ///     request timeout, and asks for no reply wider than a frame this client reads: a wider one would fail the
    ///     whole link instead of the poll.
    /// </summary>
    private async Task<PolledMessagesRental> PollPartitionMessagesRentedAsync(Identifier streamId, Identifier topicId,
        uint? partitionId, Consumer consumer, PollingStrategy pollingStrategy, uint count, bool autoCommit,
        CancellationToken token, ulong generation, DeferredPollOptions? deferred = null)
    {
        var messageBufferSize = CalculateMessageBufferSize(streamId, topicId, consumer)
                                + (deferred is null ? 0 : TcpContracts.DEFERRED_POLL_TAIL_SIZE);
        var payload = ArrayPool<byte>.Shared.Rent(messageBufferSize);
        IMemoryOwner<byte>? responseBuffer = null;

        try
        {
            if (deferred is not null)
            {
                deferred = deferred with
                {
                    MaxBytes = Math.Min(deferred.MaxBytes,
                        (uint)Math.Max(0, _configuration.MaxResponseFrameSize - VsrHeader.HEADER_SIZE))
                };
            }

            TcpContracts.GetMessages(payload.AsSpan(0, messageBufferSize), consumer, streamId,
                topicId, pollingStrategy, count, autoCommit, partitionId ?? 0, deferred);

            var body = payload.AsMemory(0, messageBufferSize);
            var code = deferred is null ? CommandCodes.POLL_MESSAGES_CODE : CommandCodes.POLL_MESSAGES_DEFERRED_CODE;
            responseBuffer = await SendRoutedAsync(code, PartitionTarget(code, body.Span), body,
                pollingStrategy.Context, token, deferred?.RequestTimeout, generation);
            if (responseBuffer.Memory.Length == 0)
            {
                responseBuffer.Dispose();
                return new PolledMessagesRental(EmptyMemoryOwner.Instance)
                {
                    PartitionId = 0,
                    CurrentOffset = 0,
                    Messages = [],
                    RequestStart = pollingStrategy
                };
            }

            var rental = BinaryMapper.MapRentedMessages(responseBuffer.Memory, responseBuffer,
                _configuration.MessageEncryptor);
            rental.RequestStart = pollingStrategy;
            return rental;
        }
        catch
        {
            responseBuffer?.Dispose();
            throw;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(payload);
        }
    }

    // Server-side autoCommit commits the batch offset before the client decrypts, so a decryption failure
    // would permanently skip the whole batch. IggyConsumer guards this too, but the raw poll is public and
    // bypasses that path. Opt out via IggyClientConfigurator.AllowAutoCommitWithEncryptor.
    private void ThrowIfAutoCommitWithEncryptor(bool autoCommit)
    {
        if (autoCommit && _configuration.MessageEncryptor is not null && !_configuration.AllowAutoCommitWithEncryptor)
        {
            throw new InvalidOperationException(
                "AutoCommit with a message encryptor risks silent message loss: the offset is committed before decryption. Poll with autoCommit false, or set AllowAutoCommitWithEncryptor.");
        }
    }

    private Task<SendMessagesResponse> SendMessagesCoreAsync(Identifier streamId, Identifier topicId,
        Partitioning partitioning, ReadOnlySpan<Message> messages, CancellationToken token, long? deadline = null,
        ulong? startedUnder = null, SendSelection? selection = null)
    {
        var encryptor = _configuration.MessageEncryptor;

        // With an encryptor this is an upper bound. The fill reports the size actually written and only that
        // prefix is sent. Reserve the 256-byte VSR header headroom up front so MutationLanes frames in place
        // without allocating or copying the batch a second time.
        var metadataLength = 2 + streamId.Length + 2 + topicId.Length
                             + 2 + partitioning.Length + 4 + 4;
        var maxMessageBufferSize = TcpMessageStreamHelpers.CalculateMessageBytesCount(messages, encryptor)
                                   + metadataLength;

        var frameBuffer = PooledFrameBuffer.Rent(maxMessageBufferSize);
        int bodySize;
        try
        {
            bodySize = TcpContracts.CreateMessage(
                frameBuffer.RawBuffer.AsSpan(VsrHeader.HEADER_SIZE, maxMessageBufferSize), streamId,
                topicId, partitioning, messages, encryptor);
            frameBuffer.BodyLength = bodySize;
        }
        catch
        {
            frameBuffer.Dispose();
            throw;
        }

        return SendConfirmedAndDisposeAsync(frameBuffer, streamId, topicId, partitioning, token, deadline, startedUnder,
            selection);
    }

    private async Task<SendMessagesResponse> SendConfirmedAndDisposeAsync(PooledFrameBuffer frameBuffer,
        Identifier streamId, Identifier topicId, Partitioning partitioning, CancellationToken token, long? deadline,
        ulong? startedUnder, SendSelection? selection = null)
    {
        try
        {
            var body = frameBuffer.BodyMemory;
            SendTarget target;
            if (partitioning.Kind == Enums.Partitioning.PartitionId && partitioning.Bytes.Length == sizeof(uint))
            {
                var partitionId = BinaryPrimitives.ReadUInt32LittleEndian(partitioning.Bytes);
                target = new SendTarget(new PartitionRouteKey(streamId, topicId, partitionId), null);
                if (selection?.KeyHash is not null)
                {
                    var partitionOffset = 4 + 2 + streamId.Length + 2 + topicId.Length + 2;
                    selection.EncodedPartition = body.Slice(partitionOffset, sizeof(uint));
                }
            }
            else
            {
                target = ParseSendTarget(body.Span, out var partitionOffset);
                if (selection?.KeyHash is not null)
                {
                    selection.EncodedPartition = body.Slice(partitionOffset, sizeof(uint));
                }
            }
            TimeSpan? left = deadline is { } end ? TimeSpan.FromMilliseconds(end - Environment.TickCount64) : null;
            if (left <= TimeSpan.Zero)
            {
                token.ThrowIfCancellationRequested();
                throw PollNotAccepted();
            }

            using var responseBuffer = await RunClientOperationAsync(CommandCodes.SEND_MESSAGES_CODE, body, null,
                target, token, timeout: left, startedUnder: startedUnder, selection: selection,
                preFramed: frameBuffer);
            return BinaryMapper.MapSendMessages(responseBuffer.Memory.Span);
        }
        finally
        {
            frameBuffer.Dispose();
        }
    }

    private static ReadOnlySpan<Message> AsSpan(IList<Message> messages)
    {
        return messages switch
        {
            Message[] array => array,
            List<Message> list => CollectionsMarshal.AsSpan(list),
            _ => messages.ToArray()
        };
    }

    private async Task TryEstablishConnectionAsync(bool autoLogin, CancellationToken token, SignInOwner owner,
        bool continues = false)
    {
        var attempts = 0;
        var candidates = DialCandidates();
        try
        {
            while (true)
            {
                EnsureSignInOwner(owner.Generation);
                Exception? lastError = null;
                Exception? configurationError = null;
                foreach (var endpoint in candidates)
                {
                    EnsureSignInOwner(owner.Generation);
                    VsrConnection connection;
                    try
                    {
                        connection = await DialReplicaAsync(endpoint, token);
                    }
                    catch (Exception error) when (!token.IsCancellationRequested && !_disposed)
                    {
                        lastError = error;
                        if (IsConnectionConfigurationFault(error))
                        {
                            configurationError = error;
                        }
                        continue;
                    }
                    lock (_pollRoutingGate)
                    {
                        try
                        {
                            EnsureSignInOwner(owner.Generation);
                        }
                        catch
                        {
                            connection.Dispose();
                            throw;
                        }
                        _connection = connection;
                        _connectedAddress = endpoint;
                        _currentAddress = endpoint;
                        SetConnectionState(ConnectionState.Connected);
                    }
                    try
                    {
                        if (autoLogin && SignInSettings() is { } settings)
                        {
                            if (await ResumeSessionAsync(token, owner.Generation))
                            {
                                var rosterGeneration = _consensusSession.Generation;
                                var roster = await ReadClusterMetadataOnReadyLinkAsync(token);
                                if (roster is { } discovered)
                                {
                                    RememberRoster(discovered.Metadata, discovered.Commit, rosterGeneration,
                                        discovered.Cluster);
                                }
                            }
                            else
                            {
                                await AutoLoginAsync(settings, token, owner, continues);
                            }
                        }
                        return;
                    }
                    catch
                    {
                        await DropConnectionAsync();
                        if (_consensusSession.Ended(owner.Generation) is null)
                        {
                            SetConnectionState(ConnectionState.Disconnected);
                        }
                        throw;
                    }
                }
                if (configurationError is not null)
                {
                    throw configurationError;
                }
                if (!_configuration.ReconnectionSettings.Enabled
                    || _configuration.ReconnectionSettings.MaxRetries > 0 && attempts >= _configuration.ReconnectionSettings.MaxRetries)
                {
                    owner.DialRetriesExhausted = true;
                    throw lastError ?? new NotConnectedException();
                }
                if (continues && _configuration.ReconnectionSettings.MaxRetries == 0)
                {
                    // Release the connect gate between candidate sweeps during background recovery so a manual
                    // ConnectAsync can intervene instead of blocking for the whole outage.
                    throw lastError ?? new NotConnectedException();
                }
                EnsureSignInOwner(owner.Generation);
                await Task.Delay(ReconnectDelay(attempts++), token);
            }
        }
        catch
        {
            SetConnectionState(ConnectionState.Disconnected, ConnectionState.Connecting);
            throw;
        }
    }

    private async Task DropConnectionAsync()
    {
        await _sendingSemaphore.WaitAsync(CancellationToken.None);
        try
        {
            _connection?.Dispose();
            _connection = null;
        }
        finally
        {
            _sendingSemaphore.Release();
        }
    }

    private string[] DialCandidates()
    {
        return DialCandidates(_currentAddress, _baseAddress, _rosterAddresses);
    }

    /// <summary>
    ///     The endpoints one connect dials, likeliest first: where the client currently is, the address it was
    ///     configured with, then the roster it learned while connected. Duplicates are dropped, so an endpoint the
    ///     roster merely spells differently does not earn a second attempt.
    /// </summary>
    internal static string[] DialCandidates(string currentAddress, string baseAddress, string[] rosterAddresses)
    {
        var candidates = new List<string>();
        if (!string.IsNullOrEmpty(currentAddress))
        {
            candidates.Add(currentAddress);
        }

        foreach (var endpoint in rosterAddresses.Prepend(baseAddress))
        {
            if (!string.IsNullOrEmpty(endpoint) &&
                !candidates.Exists(known => ServerAddress.IsSame(known, endpoint)))
            {
                candidates.Add(endpoint);
            }
        }

        return candidates.ToArray();
    }

    private async Task AutoLoginAsync(AutoLoginSettings settings, CancellationToken token, SignInOwner owner,
        bool continues = false)
    {
        var personalAccessToken = !string.IsNullOrEmpty(settings.PersonalAccessToken);
        var code = personalAccessToken ? CommandCodes.LOGIN_REGISTER_WITH_PAT_CODE : CommandCodes.LOGIN_REGISTER_CODE;
        var message = SerializeSignIn(settings, personalAccessToken);
        await LoginRegisterCoreAsync(code, message, settings, token, owner, continues);
    }

    private static byte[] SerializeSignIn(AutoLoginSettings settings, bool personalAccessToken)
    {
        var secret = LoginRegister.CreateBindSecret();
        return personalAccessToken
            ? LoginRegister.SerializeWithPersonalAccessToken(settings.PersonalAccessToken, secret)
            : LoginRegister.Serialize(settings.Username, settings.Password, secret);
    }

    /// <summary>Whether the server definitively refused the credential supplied to a register.</summary>
    private static bool IsSignInRefusal(Exception error) => error is IggyInvalidStatusCodeException
    {
        FromServer: true,
        StatusCode: VsrError.UNAUTHENTICATED or VsrError.INVALID_CREDENTIALS or VsrError.INVALID_USERNAME
            or VsrError.INVALID_PASSWORD or VsrError.USER_INACTIVE or VsrError.INVALID_PERSONAL_ACCESS_TOKEN
            or VsrError.PERSONAL_ACCESS_TOKEN_EXPIRED or VsrError.INVALID_FORMAT
    };

    private AutoLoginSettings? SignInSettings()
    {
        lock (_pollRoutingGate)
        {
            return _signInWithdrawn ? null : _rememberedLogin
                ?? (_configuration.AutoLoginSettings.Enabled
                    ? _configuredLoginOverride ?? _configuration.AutoLoginSettings : null);
        }
    }

    private async Task<Stream> CreateSslStreamAndAuthenticate(Socket socket, TlsSettings tlsSettings,
        CancellationToken token)
    {
        ValidateCertificatePath(tlsSettings.CertificatePath);

        var customCaStore = new X509Certificate2Collection();
        try
        {
            customCaStore.ImportFromPemFile(tlsSettings.CertificatePath);
        }
        catch (CryptographicException error)
        {
            throw new InvalidCertificatePathException(tlsSettings.CertificatePath, error.Message, error);
        }
        if (customCaStore.Count == 0)
        {
            throw new InvalidCertificatePathException(tlsSettings.CertificatePath, "No PEM certificates found.");
        }
        var stream = new NetworkStream(socket, true);
        var sslStream = new SslStream(stream, false, (sender, certificate, chain, errors) =>
            RemoteCertificateValidationCallback(sender, certificate, chain, errors, customCaStore));
        try
        {
            // The token carries the dial bound when other endpoints are queued behind this one: a peer that
            // accepts TCP and never answers the ClientHello has no deadline of its own here either.
            await sslStream.AuthenticateAsClientAsync(
                new SslClientAuthenticationOptions { TargetHost = tlsSettings.Hostname }, token);
        }
        catch
        {
            // A handshake that failed leaves the stream owning the socket, and the sweep moves on to the
            // next endpoint: undisposed, both leak for as long as the client lives.
            await sslStream.DisposeAsync();
            throw;
        }

        return sslStream;
    }

    private static bool IsConnectionConfigurationFault(Exception error)
    {
        // Local configuration faults cannot heal on retry. Peer handshake failures still allow fallback.
        return error is InvalidBaseAddressException or InvalidCertificatePathException;
    }

    private async Task SendAckAsync(int code, ReadOnlyMemory<byte> body, CancellationToken token)
    {
        using IMemoryOwner<byte> _ = await SendWithResponseAsync(code, body, token: token);
    }

    private async Task<Page<T>> ReadPageAsync<T>(int code, Identifier[] parents, NamedPageQuery query,
        PageItemReader<T> readItem, CancellationToken token, long? deadline = null, ulong? startedUnder = null)
    {
        ArgumentNullException.ThrowIfNull(query);
        query.Validate();
        using IMemoryOwner<byte> responseBuffer = await SendWithResponseAsync(code,
            TcpContracts.GetPage(query, parents), token: token, deadline: deadline, startedUnder: startedUnder);

        return BinaryMapper.MapPage(responseBuffer.Memory.Span, readItem);
    }

    /// <summary>
    ///     Reads pages until one has no next cursor. The result is not one consistent read: an entity that someone
    ///     creates or deletes during the walk can be in it or not. The walk is one call, so every page keeps the
    ///     sign-in and the deadline that the walk started with.
    /// </summary>
    private async Task<IReadOnlyList<T>> ReadWholeListAsync<T>(int code, Identifier[] parents,
        PageItemReader<T> readItem, CancellationToken token, long? deadline = null)
    {
        var walkDeadline = deadline ?? Environment.TickCount64 + VsrRequestTimeoutMs;
        var generation = _consensusSession.Generation;
        var items = new List<T>();
        var query = WholeListQuery;
        Page<T> page;
        do
        {
            page = await ReadPageAsync(code, parents, query, readItem, token, walkDeadline, generation);
            if (page.Next is { } next && next.Equals(query.Page.Cursor))
            {
                throw new MalformedResponseException(
                    "The server answered the page cursor it was sent, so the list walk would not end.");
            }

            items.AddRange(page.Items);
            query = query with { Page = query.Page with { Cursor = page.Next } };
        } while (page.Next is not null);

        return items;
    }

    internal async Task<IMemoryOwner<byte>> SendWithResponseAsync(int code, ReadOnlyMemory<byte> body,
        CancellationToken token = default, PartitionContext? capturedContext = null, long? deadline = null,
        ulong? startedUnder = null)
    {
        TimeSpan? remaining = deadline is { } end ? TimeSpan.FromMilliseconds(end - Environment.TickCount64) : null;
        if (remaining <= TimeSpan.Zero)
        {
            token.ThrowIfCancellationRequested();
            throw PollNotAccepted();
        }
        if (code is CommandCodes.SEND_MESSAGES_CODE or CommandCodes.POLL_MESSAGES_CODE
            or CommandCodes.POLL_MESSAGES_DEFERRED_CODE
            or CommandCodes.GET_CONSUMER_OFFSET_CODE or CommandCodes.STORE_CONSUMER_OFFSET_CODE
            or CommandCodes.DELETE_CONSUMER_OFFSET_CODE)
        {
            return await SendRoutedAsync(code, PartitionTarget(code, body.Span), body, capturedContext, token, remaining,
                startedUnder);
        }
        if (VsrOperations.ForCode(code) is not (VsrOperation.Register or VsrOperation.Logout))
        {
            return await RunClientOperationAsync(code, body, capturedContext, null, token, timeout: remaining,
                startedUnder: startedUnder);
        }
        return await SendSessionControlAsync(code, body, token, startedUnder);
    }

    private async Task<IMemoryOwner<byte>> SendSessionControlAsync(int code, ReadOnlyMemory<byte> body,
        CancellationToken token, ulong? owner, Action? onSending = null)
    {
        var deadline = Environment.TickCount64 + VsrRequestTimeoutMs;
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(token);
        cancellation.CancelAfter(VsrRequestTimeoutMs);
        await _sendingSemaphore.WaitAsync(cancellation.Token);
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            SessionFrame frame;
            lock (_pollRoutingGate)
            {
                if (owner is { } generation)
                {
                    EnsureSignInOwner(generation);
                }
                frame = _consensusSession.Resolve(VsrOperations.ForCode(code));
            }
            var connection = _connection is { IsReady: true } bootstrap
                ? bootstrap : ReadyReplicaLinks().FirstOrDefault() ?? throw new NotConnectedException();
            onSending?.Invoke();
            // The attempt keeps the deadline itself and returns the refusal it holds at the deadline. A timer token
            // would end its retry pause with a cancellation, which reads as an unknown outcome.
            var attempt = await connection.SendAttemptAsync(code, body, deadline, deadline, HasSensitiveReply(code),
                token, retainedFrame: frame);
            if (attempt.Error is null)
            {
                if (VsrOperations.ForCode(code) == VsrOperation.Register)
                {
                    try
                    {
                        var registered = LoginRegister.Deserialize(attempt.Response!.Memory.Span);
                        var protocol = LoginRegister.Negotiate(registered.ServerProtocolVersion);
                        connection.Protocol = LoginRegister.PROTOCOL_VERSION_MIN;
                        if (protocol != LoginRegister.PROTOCOL_VERSION_MIN)
                        {
                            var binding = await BindSessionAsync(connection, frame.ClientId, registered.Session,
                                token, protocol, LoginRegister.ReadBindSecret(body.Span));
                            if (binding.Error is { } error)
                            {
                                ExceptionDispatchInfo.Throw(CallerError(error));
                            }
                            binding.Response!.Dispose();
                        }
                        connection.SessionBound = true;
                    }
                    catch
                    {
                        attempt.Response!.Dispose();
                        throw;
                    }
                }
                return attempt.Response!;
            }
            if (VsrOperations.ForCode(code) == VsrOperation.Register
                && attempt.Error is VsrSessionEvictedException { InnerException: { } rejection })
            {
                ExceptionDispatchInfo.Throw(rejection);
            }
            if (attempt.RequestStarted && attempt.Error is not IggyInvalidStatusCodeException
                { FromServer: true, StatusCode: not VsrError.TRANSIENT_NOT_COMMITTED })
            {
                throw new VsrRequestOutcomeUnknownException(attempt.Error);
            }
            ExceptionDispatchInfo.Throw(CallerError(attempt.Error));
            throw new InvalidOperationException();
        }
        finally
        {
            _sendingSemaphore.Release();
        }
    }

    private static int CalculateMessageBufferSize(Identifier streamId, Identifier topicId, Consumer consumer)
    {
        // Original: 14 + 5 + 2 + streamId.Length + 2 + topicId.Length + 2 + consumer.Id.Length
        // Added 1 byte for partition flag
        return 15 + 5 + 2 + streamId.Length + 2 + topicId.Length + 2 + consumer.ConsumerId.Length;
    }

    /// <summary>
    ///     Swaps the state and enqueues the event under <see cref="_pollRoutingGate" />.
    /// </summary>
    private void SetConnectionState(ConnectionState next, ConnectionState? expected = null)
    {
        lock (_pollRoutingGate)
        {
            var previous = State;
            if (previous == next || expected is not null && previous != expected)
            {
                return;
            }

            Volatile.Write(ref _stateValue, (int)next);
            _connectionEvents.Publish(new ConnectionStateChangedEventArgs(previous, next));
        }
    }

    private void ValidateCertificatePath(string tlsCertificatePath)
    {
        if (string.IsNullOrEmpty(tlsCertificatePath)
            || !File.Exists(tlsCertificatePath))
        {
            throw new InvalidCertificatePathException(tlsCertificatePath);
        }
    }

    private bool RemoteCertificateValidationCallback(object sender, X509Certificate? certificate, X509Chain? chain,
        SslPolicyErrors sslPolicyErrors, X509Certificate2Collection customCaStore)
    {
        if (sslPolicyErrors == SslPolicyErrors.None)
        {
            return true;
        }

        if (certificate is null)
        {
            return false;
        }

        if (certificate is not X509Certificate2 serverCert)
        {
            serverCert = new X509Certificate2(certificate);
        }

        if (customCaStore.Any(ca => ca.Thumbprint == serverCert.Thumbprint))
        {
            if (DateTime.UtcNow <= serverCert.NotAfter && DateTime.UtcNow >= serverCert.NotBefore)
            {
                return true;
            }

            _logger.LogError(
                "Server certificate matches trusted key but is expired. Valid from {NotBefore} to {NotAfter}",
                serverCert.NotBefore, serverCert.NotAfter);
            return false;
        }


        using var customChain = new X509Chain();
        customChain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        customChain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        foreach (var ca in customCaStore)
        {
            customChain.ChainPolicy.CustomTrustStore.Add(ca);
            customChain.ChainPolicy.ExtraStore.Add(ca);
        }

        customChain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;

        if (customChain.Build(new X509Certificate2(certificate)))
        {
            if (!sslPolicyErrors.HasFlag(SslPolicyErrors.RemoteCertificateNameMismatch))
            {
                return true;
            }

            _logger.LogError("Custom CA chain is valid, but hostname does not match");
            return false;
        }

        foreach (var chainStatus in customChain.ChainStatus)
        {
            _logger.LogWarning("Certificate validation failed: {ChainStatus} - {StatusInformation}", chainStatus.Status,
                chainStatus.StatusInformation);
        }

        return false;
    }
}
