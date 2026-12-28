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

using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Extensions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.Kinds;
using Apache.Iggy.Utils;
using Microsoft.Extensions.Logging;

namespace Apache.Iggy.Consumers;

/// <summary>
///     Hands over the messages of a topic one at a time, on a <see cref="PartitionReader" />: a standalone consumer
///     reads the partitions of its configuration, a consumer group reads the assignment of its member.
///     A later receive or handler loop resumes the unread remainder of its batch. Use one loop at a time.
/// </summary>
/// <remarks>
///     <para>
///         <see cref="IggyConsumerConfig.PollOptions" /> holds the <see cref="CommitPolicy" />. With
///         <see cref="CommitMode.Manual" /> the application commits <see cref="ReceivedMessage.Checkpoint" /> with
///         <see cref="CommitAsync" />. With <see cref="CommitMode.OnRead" /> the server stores the offset of each read,
///         and <see cref="ShutdownAsync(CancellationToken)" /> moves it back to the last message handed over. With
///         <see cref="CommitMode.Auto" /> the consumer counts each message, with <see cref="CommitAfter.Delivery" />
///         when it is handed over, with <see cref="CommitAfter.Processing" /> when a stream advances, a later loop
///         starts, or a handler returns with success, and with <see cref="CommitAfter.Marked" />
///         on <see cref="Mark" />. It stores the latest counted position at the interval or the event of the policy,
///         before a rebalance takes a partition away, and on shutdown.
///     </para>
///     <para>
///         A read error that the reader retries by itself does not end the stream, it reaches the callbacks of
///         <see cref="SubscribeToErrorEvents" />. An error that stops a partition (<see cref="ReadException.StopsPartition" />)
///         ends the stream with its <see cref="ReadException" />, as a message that does not decode does, and the
///         partition reads nothing until <see cref="SeekAsync" />. <see cref="ReadException.IsResumable" /> says that a
///         seek to <see cref="PollingStrategy.Next" /> reads it again after its stored offset. A lost read
///         (<see cref="ReadException.Lost" />, status 14010) also ends the stream. Its last offset can be unknown.
///         Check <see cref="ReadException.StopsPartition" /> to determine whether the partition needs a seek.
///     </para>
/// </remarks>
public partial class IggyConsumer : IAsyncDisposable
{
    private const int ConsumerGroupAlreadyExists = 5004;
    private const int StateReading = 1;
    private const int StateShutDown = 2;

    private readonly IIggyClient _client;
    private readonly IggyConsumerConfig _config;
    private readonly EventAggregator<ConsumerErrorEventArgs> _consumerErrorEvents;
    private readonly AsyncLocal<long> _currentHandlingId = new();
    private readonly SemaphoreSlim _initialization = new(1, 1);
    private readonly ILogger<IggyConsumer> _logger;
    private readonly ILoggerFactory _loggerFactory;
    private readonly CancellationTokenSource _lifetime = new();
    private readonly object _shutdownGate = new();

    private long _nextHandlingId;
    private long _activeHandlingId;
    private TaskCompletionSource? _handlingDone;
    private TaskCompletionSource? _shutdown;
    private bool _selfShutdown;
    private CancellationTokenSource? _selfShutdownTokenSource;
    private PartitionReader? _reader;
    private PolledMessages? _currentBatch;
    private int _nextMessageIndex;
    private int _receiving;
    private int _state;

    /// <summary>
    ///     Initializes a new instance of the <see cref="IggyConsumer" /> class
    /// </summary>
    /// <param name="client">The Iggy client for server communication</param>
    /// <param name="config">Consumer configuration settings</param>
    /// <param name="loggerFactory">Logger for creating loggers</param>
    public IggyConsumer(IIggyClient client, IggyConsumerConfig config, ILoggerFactory loggerFactory)
    {
        _client = client;
        _config = config;
        _loggerFactory = loggerFactory;
        _logger = loggerFactory.CreateLogger<IggyConsumer>();
        _consumerErrorEvents = new EventAggregator<ConsumerErrorEventArgs>(loggerFactory);
    }

    /// <summary>Whether this consumer has been initialized via <see cref="InitAsync" />.</summary>
    protected bool IsInitialized => Volatile.Read(ref _state) == StateReading;

    /// <summary>
    ///     Whether <see cref="ShutdownAsync(CancellationToken)" /> has started. The receive loops end once it has.
    /// </summary>
    private protected bool IsDisposed => Volatile.Read(ref _state) == StateShutDown;

    /// <summary>
    ///     The partitions that the consumer reads: those of its configuration, or the current assignment of a group
    ///     member.
    /// </summary>
    public IReadOnlyList<uint> Partitions => _reader?.Partitions ?? [];

    /// <summary>
    ///     Shuts the consumer down as <see cref="ShutdownAsync()" /> does, and logs its error instead of throwing it.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        try
        {
            await ShutdownAsync();
        }
        catch (Exception error)
        {
            _logger.LogWarning(error, "Shutting the consumer down failed.");
        }

        GC.SuppressFinalize(this);
    }

    /// <summary>
    ///     Connects the client when the consumer created it, creates the consumer group when it is missing and the
    ///     configuration asks for it, and starts the reader, which joins the group. If
    ///     <see cref="ShutdownAsync(CancellationToken)" /> starts during initialization, it cancels connection,
    ///     login and group lookups. It waits for group creation or a join in progress, then closes the reader
    ///     and leaves the group. Initialization cannot succeed after shutdown starts.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The consumer was shut down.</exception>
    /// <exception cref="VsrRequestOutcomeUnknownException">
    ///     The create of the group or the join has an unknown outcome. The consumer abandons it in the client first, so
    ///     the next init can create the group and join. A join that landed keeps the member in the group until the
    ///     session ends.
    /// </exception>
    public async Task InitAsync(CancellationToken ct = default)
    {
        await _initialization.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(IsDisposed, this);
            if (IsInitialized)
            {
                return;
            }

            using var preJoin = CancellationTokenSource.CreateLinkedTokenSource(ct, _lifetime.Token);
            Consumer consumer;
            try
            {
                await _client.ConnectAsync(preJoin.Token);
                if (!string.IsNullOrEmpty(_config.Login) && !_config.CreateIggyClient)
                {
                    await _client.LoginUserAsync(_config.Login, _config.Password, preJoin.Token);
                }

                consumer = _config.Consumer;
                if (consumer.Type == ConsumerType.ConsumerGroup)
                {
                    consumer = await PrepareGroupAsync(preJoin.Token, ct);
                }
            }
            catch (OperationCanceledException) when (IsDisposed && !ct.IsCancellationRequested)
            {
                throw new ObjectDisposedException(nameof(IggyConsumer));
            }

            ObjectDisposedException.ThrowIf(IsDisposed, this);
            var builder = _client.Reader(_config.StreamId, _config.TopicId, consumer)
                .WithStart(_config.PollingStrategy)
                .WithOptions(_config.PollOptions)
                .WithLoggerFactory(_loggerFactory)
                .CountingMessages()
                .WithRejoinCheck(_config.RejoinCheck);
            if (consumer.Type == ConsumerType.Consumer)
            {
                builder.WithPartitions([.. _config.Partitions]);
            }

            if (_config.RetryInterval is { } retryInterval)
            {
                builder.WithRetryInterval(retryInterval);
            }

            _reader = await builder.BuildAsync(ct);
            var shutDown = false;
            lock (_shutdownGate)
            {
                if (_state == StateShutDown)
                {
                    shutDown = true;
                }
                else
                {
                    Volatile.Write(ref _state, StateReading);
                }
            }

            if (shutDown)
            {
                throw new ObjectDisposedException(nameof(IggyConsumer));
            }
        }
        finally
        {
            _initialization.Release();
        }
    }

    /// <summary>
    ///     Receives messages one at a time. The stream ends once the consumer shuts down. With
    ///     <see cref="CommitAfter.Processing" /> a message counts when this stream advances, a later receive or
    ///     handler loop starts, or the consumer shuts down.
    /// </summary>
    /// <param name="ct">Cancellation token to stop receiving messages</param>
    /// <exception cref="ConsumerNotInitializedException">Thrown when InitAsync has not been called</exception>
    /// <exception cref="InvalidOperationException">Another receive or handler loop is active.</exception>
    public async IAsyncEnumerable<ReceivedMessage> ReceiveAsync([EnumeratorCancellation] CancellationToken ct = default)
    {
        using var loop = EnterLoop();
        CountProcessed();
        while (await NextBatchAsync(ct) is { } batch)
        {
            var messages = batch.Messages;
            var count = messages.Count;
            while (_nextMessageIndex < count && ReferenceEquals(Volatile.Read(ref _currentBatch), batch))
            {
                if (ct.IsCancellationRequested || IsDisposed)
                {
                    yield break;
                }

                var index = _nextMessageIndex;
                var message = messages[index];
                if (!Reader.TryAdvanceStreamedMessage(batch, message.Header.Offset, index == count - 1))
                {
                    break;
                }
                _nextMessageIndex = index + 1;
                yield return new ReceivedMessage
                {
                    Message = message,
                    CurrentOffset = message.Header.Offset,
                    PartitionId = batch.PartitionId,
                    Context = batch.Context,
                    LazyCheckpointStamp = batch.Stamp
                };
            }
            CountProcessed();
        }
    }

    /// <summary>
    ///     Hands each message to <paramref name="handler" /> until the consumer shuts down or a handler fails. With
    ///     <see cref="CommitAfter.Delivery" /> a message counts before its handler runs, with
    ///     <see cref="CommitAfter.Processing" /> only after its handler returned with success. On handler failure the
    ///     batch cursor rewinds under <see cref="CommitAfter.Processing" />, <see cref="CommitAfter.Marked" /> and
    ///     <see cref="CommitPolicy.Manual" />, so the next <see cref="ConsumeAsync" /> delivers that message again. A
    ///     <see cref="ShutdownAsync(CancellationToken)" /> from outside the handler waits for the handler that runs.
    ///     When the handler itself calls <see cref="ShutdownAsync(CancellationToken)" />, this loop counts the handled
    ///     message after the handler succeeds and closes the reader. A handler error takes priority over a close
    ///     error. A later shutdown call still reports the close error.
    /// </summary>
    /// <exception cref="Exception">The error of the first handler that failed. Its message is not counted.</exception>
    /// <exception cref="InvalidOperationException">Another receive or handler loop is active.</exception>
    public async Task ConsumeAsync(Func<ReceivedMessage, CancellationToken, Task> handler,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        using var loop = EnterLoop();
        CountProcessed();
        while (await NextBatchAsync(ct) is { } batch)
        {
            while (CanDeliver(batch))
            {
                var index = _nextMessageIndex;
                var message = batch.Messages[index];
                var offset = message.Header.Offset;
                var endsBatch = index == batch.Messages.Count - 1;
                long handlingId;
                lock (_shutdownGate)
                {
                    if (ct.IsCancellationRequested || _state == StateShutDown)
                    {
                        return;
                    }

                    handlingId = ++_nextHandlingId;
                    _activeHandlingId = handlingId;
                }

                _nextMessageIndex = index + 1;
                _currentHandlingId.Value = handlingId;
                Exception? handlerError = null;
                TaskCompletionSource? selfShutdownTcs = null;
                CancellationTokenSource? selfShutdownCts = null;
                TaskCompletionSource? handlingDone = null;
                try
                {
                    if (!Reader.TryDeliverMessage(batch, offset, endsBatch, streamed: false))
                    {
                        _nextMessageIndex = index;
                        return;
                    }
                    await handler(new ReceivedMessage
                    {
                        Message = message,
                        CurrentOffset = offset,
                        PartitionId = batch.PartitionId,
                        Context = batch.Context,
                        LazyCheckpointStamp = batch.Stamp
                    }, ct);
                    if (_config.PollOptions.Commit.Settings?.After == CommitAfter.Processing)
                    {
                        Reader.CountDelivered(batch, offset, 1, endsBatch);
                    }
                }
                catch (Exception error)
                {
                    if (RewindsOnHandlerFailure())
                    {
                        _nextMessageIndex = index;
                    }

                    handlerError = error;
                }
                finally
                {
                    _currentHandlingId.Value = 0;
                    lock (_shutdownGate)
                    {
                        if (_activeHandlingId == handlingId)
                        {
                            _activeHandlingId = 0;
                            handlingDone = _handlingDone;
                            _handlingDone = null;
                        }

                        if (_selfShutdown)
                        {
                            _selfShutdown = false;
                            selfShutdownTcs = _shutdown;
                            selfShutdownCts = _selfShutdownTokenSource;
                            _selfShutdownTokenSource = null;
                        }
                    }

                    handlingDone?.TrySetResult();
                }

                if (selfShutdownTcs is not null)
                {
                    var closeToken = selfShutdownCts?.Token ?? CancellationToken.None;
                    try
                    {
                        if (handlerError is not null)
                        {
                            try
                            {
                                await CompleteShutdownAsync(selfShutdownTcs, closeToken, null);
                            }
                            catch (Exception closeError)
                            {
                                _logger.LogWarning(closeError,
                                    "Shutting the consumer down after a failed handler failed.");
                            }

                            ExceptionDispatchInfo.Throw(handlerError);
                        }

                        await CompleteShutdownAsync(selfShutdownTcs, closeToken, null);
                        return;
                    }
                    finally
                    {
                        selfShutdownCts?.Dispose();
                    }
                }

                if (handlerError is not null)
                {
                    ExceptionDispatchInfo.Throw(handlerError);
                }
            }
        }
    }

    private bool RewindsOnHandlerFailure()
    {
        var commit = _config.PollOptions.Commit;
        return commit.Mode == CommitMode.Manual
               || commit.Settings?.After is CommitAfter.Processing or CommitAfter.Marked;
    }

    /// <summary>
    ///     Stores the offset of a checkpoint that this consumer handed over, as
    ///     <see cref="PartitionReader.CommitAsync" /> does. A cancel of <paramref name="ct" />, or the close of the
    ///     reader in <see cref="ShutdownAsync(CancellationToken)" />, ends the reads for the owner of a store refused
    ///     as not owned. The commit then fails with that refusal.
    /// </summary>
    /// <exception cref="IggyInvalidStatusCodeException">
    ///     Status 3 with <see cref="CommitMode.OnRead" />, and for a checkpoint of another consumer. The errors of the
    ///     offset store, such as status 5009 (ConsumerGroupPartitionNotOwned).
    /// </exception>
    /// <exception cref="ObjectDisposedException">The consumer or its reader has been shut down.</exception>
    public Task CommitAsync(Checkpoint checkpoint, CancellationToken ct = default)
    {
        return Reader.CommitAsync(checkpoint, ct);
    }

    /// <summary>
    ///     Counts a checkpoint under <see cref="CommitMode.Auto" />, for messages processed concurrently with
    ///     <see cref="CommitAfter.Marked" />.
    /// </summary>
    /// <exception cref="IggyInvalidStatusCodeException">Status 3 without <see cref="CommitMode.Auto" />.</exception>
    public void Mark(Checkpoint checkpoint)
    {
        Reader.Mark(checkpoint);
    }

    /// <summary>Sets the next read position of a partition, as <see cref="PartitionReader.SeekAsync" /> does.</summary>
    public async Task SeekAsync(uint partitionId, PollingStrategy start, CancellationToken ct = default)
    {
        await Reader.SeekAsync(partitionId, start, ct);
        var current = Volatile.Read(ref _currentBatch);
        if (current?.PartitionId == partitionId && !Reader.Keeps(current))
        {
            Interlocked.CompareExchange(ref _currentBatch, null, current);
        }
    }

    /// <summary>
    ///     Stops reading. It waits for an in-progress <see cref="InitAsync" /> and for a handler of
    ///     <see cref="ConsumeAsync" /> that runs, unless that handler calls it. When called by the active handler, it
    ///     marks the consumer shut down and returns immediately while <see cref="ConsumeAsync" /> counts the handled
    ///     message and runs the close after the handler returns. Otherwise it counts the last message of
    ///     <see cref="ReceiveAsync" /> under <see cref="CommitAfter.Processing" />, closes the reader through
    ///     <see cref="PartitionReader.CloseAsync(CancellationToken)" /> with <paramref name="token" />, which stores
    ///     the counted positions or moves an on read offset back and leaves the group, and disposes a client that the
    ///     consumer created. <paramref name="token" /> does not end the wait for the handler.
    /// </summary>
    /// <remarks>
    ///     The shutdown belongs to its first call. A later call waits for the first shutdown and ends as it does,
    ///     unless the handler that the first one waits for makes it, and its token does not end that shutdown. When
    ///     called from the active handler (or a task started by it), keep the source of <paramref name="token" /> alive
    ///     until <see cref="ConsumeAsync" /> completes the deferred close, otherwise any timer on that source is
    ///     disposed when the handler returns. As for the close of the reader, during an outage a shutdown can take
    ///     about one request timeout for each partition with a pending store.
    /// </remarks>
    /// <exception cref="Exception">The first failed store of the close.</exception>
    public async Task ShutdownAsync(CancellationToken token)
    {
        TaskCompletionSource? runShutdown = null;
        Task? waitHandling = null;
        Task waitTask;
        bool self;
        lock (_shutdownGate)
        {
            self = _activeHandlingId != 0 && _activeHandlingId == _currentHandlingId.Value;
            if (_shutdown is { } existing)
            {
                waitTask = existing.Task;
            }
            else
            {
                var shutdown = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _shutdown = shutdown;
                Volatile.Write(ref _state, StateShutDown);
                waitTask = shutdown.Task;
                if (self)
                {
                    _selfShutdown = true;
                    _selfShutdownTokenSource = token.CanBeCanceled
                        ? CancellationTokenSource.CreateLinkedTokenSource(token)
                        : null;
                }
                else
                {
                    runShutdown = shutdown;
                    if (_activeHandlingId != 0)
                    {
                        _handlingDone ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        waitHandling = _handlingDone.Task;
                    }
                }
            }
        }

        if (self)
        {
            return;
        }

        if (runShutdown is not null)
        {
            await CompleteShutdownAsync(runShutdown, token, waitHandling);
            return;
        }

        await waitTask;
    }

    private async Task CompleteShutdownAsync(TaskCompletionSource shutdown, CancellationToken token,
        Task? waitHandling)
    {
        try
        {
            await ShutdownOnceAsync(token, waitHandling);
            shutdown.TrySetResult();
        }
        catch (Exception error)
        {
            shutdown.TrySetException(error);
        }

        await shutdown.Task;
    }

    /// <summary>
    ///     Stops reading as <see cref="ShutdownAsync(CancellationToken)" /> does, with a token that is never canceled.
    /// </summary>
    public Task ShutdownAsync()
    {
        return ShutdownAsync(CancellationToken.None);
    }

    private async Task ShutdownOnceAsync(CancellationToken token, Task? waitHandling)
    {
        Volatile.Write(ref _currentBatch, null);
        await _lifetime.CancelAsync();
        await _initialization.WaitAsync();
        _initialization.Release();
        // The message of a running handler counts only once the handler returns with success.
        if (waitHandling is not null)
        {
            await waitHandling;
        }

        Exception? failure = null;
        if (_reader is { } reader)
        {
            try
            {
                await reader.CloseAsync(token);
            }
            catch (Exception error)
            {
                failure = error;
            }
        }

        if (_config.CreateIggyClient)
        {
            try
            {
                if (_reader is not null)
                {
                    await _client.LogoutUserAsync();
                }
            }
            catch (Exception error)
            {
                _logger.LogWarning(error, "The consumer could not log out its client.");
            }
            finally
            {
                _client.Dispose();
            }
        }

        _consumerErrorEvents.Clear();
        if (failure is not null)
        {
            throw failure;
        }
    }

    /// <summary>
    ///     Event raised when an error occurs during polling.
    /// </summary>
    /// <param name="callback">Callback method</param>
    public void SubscribeToErrorEvents(Func<ConsumerErrorEventArgs, Task> callback)
    {
        _consumerErrorEvents.Subscribe(callback);
    }

    /// <summary>
    ///     Unsubscribe from error events
    /// </summary>
    /// <param name="callback"></param>
    public void UnsubscribeFromErrorEvents(Func<ConsumerErrorEventArgs, Task> callback)
    {
        _consumerErrorEvents.Unsubscribe(callback);
    }

    private PartitionReader Reader => _reader ?? throw new ConsumerNotInitializedException();

    /// <summary>
    ///     The current batch while it has unread messages, otherwise the next batch of the reader. Null once the
    ///     consumer shuts down or <paramref name="ct" /> is canceled. A read error that the reader retries goes to
    ///     the error events and the reader goes on. A message that does
    ///     not decode, whose <see cref="ReadException.Skip" /> passes it, an error that stops a partition and a lost
    ///     range end the stream with their <see cref="ReadException" />. Only the error tells of a lost range, and
    ///     the error events can have no subscriber. With <paramref name="throwsRetried" /> a read error that the
    ///     reader retries is thrown too.
    /// </summary>
    private protected async Task<PolledMessages?> NextBatchAsync(CancellationToken ct, bool throwsRetried = false)
    {
        if (IsDisposed || ct.IsCancellationRequested)
        {
            return null;
        }
        if (Volatile.Read(ref _currentBatch) is { } current && CanDeliver(current))
        {
            return current;
        }
        Volatile.Write(ref _currentBatch, null);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(ct, _lifetime.Token);
        while (!IsDisposed && !ct.IsCancellationRequested)
        {
            try
            {
                var batch = await Reader.NextAsync(cancellation.Token);
                _nextMessageIndex = 0;
                Volatile.Write(ref _currentBatch, batch);
                if (IsDisposed)
                {
                    Volatile.Write(ref _currentBatch, null);
                    return null;
                }

                return batch;
            }
            catch (ReadException error) when (!throwsRetried && error.IsRetried)
            {
                _consumerErrorEvents.Publish(new ConsumerErrorEventArgs(error, error.Message));
            }
            catch (OperationCanceledException) when (IsDisposed || ct.IsCancellationRequested)
            {
                return null;
            }
            catch (Exception) when (IsDisposed)
            {
                return null;
            }
        }

        return null;
    }

    private bool CanDeliver(PolledMessages batch)
    {
        return _nextMessageIndex < batch.Messages.Count &&
               ReferenceEquals(Volatile.Read(ref _currentBatch), batch) && Reader.Keeps(batch);
    }

    private void CountProcessed() => _reader?.CountUncounted();

    private void ThrowIfNotReading()
    {
        if (!IsInitialized && !IsDisposed)
        {
            throw new ConsumerNotInitializedException();
        }
    }

    private ReceiveLoop EnterLoop()
    {
        ThrowIfNotReading();
        if (Interlocked.CompareExchange(ref _receiving, 1, 0) != 0)
        {
            throw new InvalidOperationException("Only one receive or handler loop may be active at a time.");
        }

        return new ReceiveLoop(this);
    }

    private readonly struct ReceiveLoop(IggyConsumer consumer) : IDisposable
    {
        public void Dispose()
        {
            Volatile.Write(ref consumer._receiving, 0);
        }
    }

    internal static string? GroupName(IggyConsumerConfig config)
    {
        return config.Consumer.ConsumerId.Kind == IdKind.String
            ? config.Consumer.ConsumerId.GetString()
            : config.ConsumerGroupName;
    }

    /// <summary>Creates a missing group when the configuration asks for it, and returns the group to read.</summary>
    private async Task<Consumer> PrepareGroupAsync(CancellationToken lookupToken, CancellationToken writeToken)
    {
        var name = GroupName(_config);
        if (string.IsNullOrEmpty(name))
        {
            throw new InvalidConsumerGroupNameException("Consumer group name is empty or null.");
        }

        var group = Identifier.String(name);
        if (await _client.GetConsumerGroupByIdAsync(_config.StreamId, _config.TopicId, group, lookupToken) is null)
        {
            if (!_config.CreateConsumerGroupIfNotExists)
            {
                throw new ConsumerGroupNotFoundException(name);
            }

            try
            {
                await _client.CreateConsumerGroupAsync(_config.StreamId, _config.TopicId, name, writeToken);
            }
            catch (IggyInvalidStatusCodeException error) when (error.StatusCode == ConsumerGroupAlreadyExists)
            {
            }
            catch (VsrRequestOutcomeUnknownException error)
            {
                // Otherwise the metadata writes of the client stay blocked. The next init finds the group or creates
                // it again.
                await PartitionReader.AbandonLostAsync(_client, _logger, error);
                throw;
            }
        }

        return Consumer.Group(name);
    }
}
