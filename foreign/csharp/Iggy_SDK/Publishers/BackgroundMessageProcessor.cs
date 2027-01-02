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

using System.Diagnostics;
using System.Threading.Channels;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Messages;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging;

namespace Apache.Iggy.Publishers;

/// <summary>
///     Background message processor: queues <see cref="SendUnit" /> items on a bounded channel and flushes them in
///     batches with retry/backoff, pausing while the client is disconnected. Each unit is sent in exactly one flush
///     and disposed once afterwards; it is never split, so an oversized unit ships whole in a single flush.
/// </summary>
internal sealed partial class BackgroundMessageProcessor : IAsyncDisposable
{
    private const int OperationTimeoutMs = 30_000;
    internal const long DEFAULT_MAX_QUEUED_FAILURE_PAYLOAD_BYTES = 4 * 1024 * 1024;
    private static readonly TimeSpan PostCancelWaitTimeout = TimeSpan.FromSeconds(5);

    private readonly EventAggregator<PublisherErrorEventArgs> _backgroundErrorAggregator;
    private readonly CancellationTokenSource _cancellationTokenSource;
    private readonly IIggyClient _client;
    private readonly IggyPublisherConfig _config;
    private readonly CancellationToken _disposalToken;
    private readonly object _lifecycleGate = new();
    private readonly ILogger<BackgroundMessageProcessor> _logger;
    private readonly EventAggregator<MessageBatchFailedEventArgs> _messageBatchErrorAggregator;
    private readonly int _payloadBufferBaselineCapacity;
    private readonly int _payloadBufferCapacityLimit;
    private readonly ChannelReader<SendUnit> _reader;
    private readonly List<SendUnit> _units;
    private readonly HashSet<ulong> _uncertainOperations = [];
    private readonly List<Message> _wire;
    private readonly ChannelWriter<SendUnit> _writer;
    private Task? _backgroundTask;
    private volatile bool _canSend = true;
    private TaskCompletionSource _connectionSignal = NewConnectionSignal();
    private Exception? _crashException;
    private int _discarded;
    private TaskCompletionSource _drainedSignal = CreateCompletedSignal();
    private HashSet<SendUnit>? _failed;

    // Mutated only via Interlocked; OnUnitsCompleted resolves _drainedSignal on the 1->0 transition.
    private int _inFlight;
    private int _loggedParked;
    private PooledBufferWriter _payloadBuffer;
    private int _startCount;
    private int _waitingForConnection;

    internal bool IsWaitingForConnection => Volatile.Read(ref _waitingForConnection) != 0;

    // Set by DisposeAsync so the loop finishes what it has instead of being cancelled mid-send. A send cancelled
    // after its first byte is reported as an outcome only the server knows, which would make every ordinary
    // shutdown publish a batch that may have committed twice.
    private int _stopping;

    internal int StartCount => Volatile.Read(ref _startCount);

    public BackgroundMessageProcessor(IIggyClient client, IggyPublisherConfig config, ILoggerFactory loggerFactory,
        long maxQueuedFailurePayloadBytes = DEFAULT_MAX_QUEUED_FAILURE_PAYLOAD_BYTES)
    {
        _client = client;
        _config = config;
        _logger = loggerFactory.CreateLogger<BackgroundMessageProcessor>();
        _cancellationTokenSource = new CancellationTokenSource();
        _disposalToken = _cancellationTokenSource.Token;
        _backgroundErrorAggregator = new EventAggregator<PublisherErrorEventArgs>(loggerFactory);
        _messageBatchErrorAggregator = new EventAggregator<MessageBatchFailedEventArgs>(
            loggerFactory,
            maxQueuedPayloadBytes: maxQueuedFailurePayloadBytes,
            measurePayloadBytes: static args => args.EstimatedPayloadBytes(),
            dropPayload: static args => args.WithPayloadsDropped());

        var options = new BoundedChannelOptions(config.BackgroundQueueCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false
        };

        Channel<SendUnit> channel = Channel.CreateBounded<SendUnit>(options);
        _writer = channel.Writer;
        _reader = channel.Reader;
        _units = new List<SendUnit>(config.BackgroundBatchSize);
        _wire = new List<Message>(config.BackgroundBatchSize);
        _payloadBufferBaselineCapacity = Math.Max(config.BackgroundBatchSize * 64, 1024);
        _payloadBufferCapacityLimit = _payloadBufferBaselineCapacity * 4;
        _payloadBuffer = new PooledBufferWriter(_payloadBufferBaselineCapacity);

        _client.SubscribeConnectionEvents(ClientOnOnConnectionStateChanged);
    }

    /// <summary>
    ///     Disposes the background processor, signals stop, waits up to
    ///     <see cref="IggyPublisherConfig.BackgroundDisposalTimeout" /> for graceful completion, cancels ongoing
    ///     operations and waits briefly again so an in-flight unknown outcome is still published, and releases any
    ///     queued units still holding pooled buffers. It always waits until the handlers processed the queued events
    ///     before clearing event subscriptions, and drops the events left when the limit of both waits ends.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        Task? backgroundTask;
        lock (_lifecycleGate)
        {
            if (_stopping != 0)
            {
                return;
            }

            Volatile.Write(ref _stopping, 1);
            backgroundTask = _backgroundTask;
        }

        _client.UnsubscribeConnectionEvents(ClientOnOnConnectionStateChanged);
        _writer.TryComplete();
        SignalConnectionStateChanged();

        var backgroundTaskTimedOut = false;
        var postCancelWait = PostCancelWaitTimeout;
        if (backgroundTask != null)
        {
            LogWaitingForBackgroundTask();
            try
            {
                await backgroundTask.WaitAsync(_config.BackgroundDisposalTimeout);
                LogBackgroundTaskCompleted();
            }
            catch (TimeoutException)
            {
                backgroundTaskTimedOut = true;
                LogBackgroundTaskTimeout();
            }
            catch (Exception e)
            {
                LogBackgroundProcessorError(e);
            }
            finally
            {
                await _cancellationTokenSource.CancelAsync();
                SignalConnectionStateChanged();
            }

            if (backgroundTaskTimedOut)
            {
                var canceledAt = Stopwatch.GetTimestamp();
                try
                {
                    await backgroundTask.WaitAsync(PostCancelWaitTimeout);
                    backgroundTaskTimedOut = false;
                }
                catch (TimeoutException)
                {
                }
                catch (Exception e)
                {
                    LogBackgroundProcessorError(e);
                    backgroundTaskTimedOut = false;
                }

                postCancelWait -= Stopwatch.GetElapsedTime(canceledAt);
            }
        }
        else
        {
            await _cancellationTokenSource.CancelAsync();
            DrainAndDispose();
        }

        // On timeout the orphaned task still uses the token; the CTS holds no unmanaged state after
        // CancelAsync, so skipping Dispose just leaves it to the GC.
        if (!backgroundTaskTimedOut)
        {
            _cancellationTokenSource.Dispose();
        }

        // Publish only queues an event, and Clear drops every event that its handler did not take yet. A handler that
        // hangs, or one that disposes the publisher, never lets the queue drain, so the wait needs a bound.
        try
        {
            await Task.WhenAll(_backgroundErrorAggregator.DrainAsync(), _messageBatchErrorAggregator.DrainAsync())
                .WaitAsync(postCancelWait > TimeSpan.Zero ? postCancelWait : TimeSpan.Zero);
        }
        catch (TimeoutException)
        {
            LogEventDrainTimeout();
        }

        _backgroundErrorAggregator.Clear();
        _messageBatchErrorAggregator.Clear();
    }

    /// <summary>
    ///     Starts the background message processing task. Does nothing if already running or disposed.
    /// </summary>
    public void Start()
    {
        lock (_lifecycleGate)
        {
            if (_backgroundTask is not null || _stopping != 0)
            {
                return;
            }

            var token = _cancellationTokenSource.Token;
            Interlocked.Increment(ref _startCount);
            _backgroundTask = Task.Run(() => RunBackgroundProcessor(token));
        }

        LogBackgroundProcessorStarted();
    }

    /// <summary>
    ///     Enqueues a unit for background sending, transferring ownership of any pooled buffer it holds to the
    ///     processor, which disposes the unit after it is flushed (or discarded at disposal).
    /// </summary>
    public async ValueTask EnqueueAsync(SendUnit unit, CancellationToken ct)
    {
        Interlocked.Increment(ref _inFlight);
        try
        {
            await _writer.WriteAsync(unit, ct);
        }
        catch
        {
            // The unit never entered the channel, so the processor loop will not see it; release it here.
            OnUnitsCompleted(1);
            unit.Dispose();
            throw;
        }
    }

    /// <summary>
    ///     Completes once every unit enqueued so far has been sent and disposed; resolves immediately when nothing
    ///     is in flight. If the processor is disposed while units are in flight, those units are discarded rather
    ///     than sent and this throws <see cref="OperationCanceledException" /> instead of reporting a clean drain.
    ///     If the processor crashed, queued units were discarded and this throws
    ///     <see cref="InvalidOperationException" /> carrying the crash as its inner exception.
    /// </summary>
    public async Task WaitForDrainAsync(CancellationToken ct)
    {
        var waited = false;
        while (Volatile.Read(ref _inFlight) != 0)
        {
            _disposalToken.ThrowIfCancellationRequested();
            waited = true;

            var signal = Volatile.Read(ref _drainedSignal);

            if (signal.Task.IsCompleted)
            {
                Interlocked.CompareExchange(ref _drainedSignal,
                    new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), signal);
                continue;
            }

            // Re-check after capturing: a completer may have zeroed _inFlight and resolved the previous
            // signal before this fresh one was installed, in which case nothing will ever resolve it.
            if (Volatile.Read(ref _inFlight) == 0)
            {
                continue;
            }

            await signal.Task.WaitAsync(ct);
        }

        if (waited)
        {
            _disposalToken.ThrowIfCancellationRequested();
        }

        if (Volatile.Read(ref _crashException) is { } crash)
        {
            throw new InvalidOperationException(
                "Background message processor terminated unexpectedly; queued messages were discarded.", crash);
        }

        if (Volatile.Read(ref _discarded) != 0)
        {
            throw new OperationCanceledException(
                "Background message processor was disposed while messages were still queued; queued messages were discarded.",
                _disposalToken);
        }
    }

    internal Task DrainBatchFailuresAsync(CancellationToken token = default) =>
        _messageBatchErrorAggregator.DrainAsync(token);

    public void SubscribeOnBackgroundError(Func<PublisherErrorEventArgs, Task> handler)
    {
        _backgroundErrorAggregator.Subscribe(handler);
    }

    public void UnsubscribeOnBackgroundError(Func<PublisherErrorEventArgs, Task> handler)
    {
        _backgroundErrorAggregator.Unsubscribe(handler);
    }

    public void SubscribeOnMessageBatchFailed(Func<MessageBatchFailedEventArgs, Task> handler)
    {
        _messageBatchErrorAggregator.Subscribe(handler);
    }

    public void UnsubscribeOnMessageBatchFailed(Func<MessageBatchFailedEventArgs, Task> handler)
    {
        _messageBatchErrorAggregator.Unsubscribe(handler);
    }

    private async Task RunBackgroundProcessor(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(_config.BackgroundFlushInterval);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var stopping = Volatile.Read(ref _stopping) != 0;

                if (!CanSend)
                {
                    if (stopping || !await WaitUntilCanSendAsync(ct))
                    {
                        break;
                    }

                    continue;
                }

                if (!AccumulateBatch())
                {
                    if (stopping || !await timer.WaitForNextTickAsync(ct))
                    {
                        break;
                    }

                    continue;
                }

                List<Message> wire = MaterializeWire();
                if (wire.Count > 0)
                {
                    await SendWithRetry(wire, ct);
                }

                RecycleBatch();
            }
        }
        catch (OperationCanceledException)
        {
            LogBackgroundProcessorCancelled();
        }
        catch (Exception ex)
        {
            // Latch before the finally drain zeroes _inFlight, so a drain waiter woken by the discard
            // sees the crash instead of reporting a clean drain over discarded messages.
            Volatile.Write(ref _crashException, ex);
            LogBackgroundProcessorCrashed(ex, Volatile.Read(ref _inFlight));
            _writer.TryComplete(ex);
            if (_backgroundErrorAggregator.HasSubscribers)
            {
                _backgroundErrorAggregator.Publish(new PublisherErrorEventArgs(ex,
                    "Background message processor terminated unexpectedly; all queued messages were discarded"));
            }
        }
        finally
        {
            // Close the channel before draining so no unit can slip in after the drain: once the loop is gone,
            // an accepted unit would never be sent or disposed and its producer's drain wait would hang.
            _writer.TryComplete();
            DrainAndDispose();
            LogBackgroundProcessorStopped();
        }
    }

    /// <summary>
    ///     Drains queued units into the internal batch without blocking, serializing each into the shared payload
    ///     buffer as it is read. Stops once the accumulated message count reaches
    ///     <see cref="IggyPublisherConfig.BackgroundBatchSize" /> or the accumulated payload size reaches
    ///     <see cref="IggyPublisherConfig.BackgroundMaxBatchBytes" />. A unit is never split, so either limit may
    ///     overshoot by the last unit's contribution and a unit larger than the byte limit ships whole. A unit
    ///     whose serializer throws is rolled back out and recorded in <see cref="_failed" /> so the wire pass
    ///     skips it; the remaining units still ship. The drain also stops before a unit that puts the batch's
    ///     origin timestamps more than <see cref="uint.MaxValue" /> microseconds apart, and that unit starts the
    ///     next flush.
    /// </summary>
    private bool AccumulateBatch()
    {
        _payloadBuffer.Rewind(0);
        _failed = null;

        var maxBytes = _config.BackgroundMaxBatchBytes;
        var count = 0;
        var bytes = 0;
        var earliest = ulong.MaxValue;
        var latest = ulong.MinValue;
        while (count < _config.BackgroundBatchSize
               && (maxBytes <= 0 || bytes < maxBytes)
               && _reader.TryPeek(out var unit))
        {
            // The TCP encoder refuses a batch with a wider span, and with it every send merged into the batch.
            var (unitEarliest, unitLatest) = unit.OriginTimestampRange;
            var batchEarliest = Math.Min(earliest, unitEarliest);
            var batchLatest = Math.Max(latest, unitLatest);
            if (_units.Count > 0 && batchLatest - batchEarliest > uint.MaxValue)
            {
                break;
            }

            earliest = batchEarliest;
            latest = batchLatest;
            _reader.TryRead(out _);
            _units.Add(unit);
            count += unit.Count;

            var checkpoint = _payloadBuffer.WrittenCount;
            try
            {
                unit.Serialize(_payloadBuffer);
            }
            catch (Exception ex)
            {
                _payloadBuffer.Rewind(checkpoint);
                (_failed ??= []).Add(unit);
                ReportUnitDropped(unit, ex);
            }

            bytes += _payloadBuffer.WrittenCount - checkpoint + unit.ReadyBytes;
        }

        return _units.Count > 0;
    }

    /// <summary>
    ///     Builds the reused wire-ready <see cref="Message" /> list from the units serialized by
    ///     <see cref="AccumulateBatch" />. Runs as a separate pass because the shared payload buffer can move while
    ///     it grows during serialization, so the slices are stable only once every unit has serialized. Units that
    ///     failed to materialize are rolled back out and dropped via <see cref="ReportUnitDropped" />. Encryption is
    ///     applied later by the client at send time, so an encryptor failure surfaces as a batch send failure.
    /// </summary>
    private List<Message> MaterializeWire()
    {
        ReadOnlyMemory<byte> buffer = _payloadBuffer.Written;
        _wire.Clear();
        foreach (var unit in _units)
        {
            if (_failed?.Contains(unit) == true)
            {
                continue;
            }

            var wireCount = _wire.Count;
            try
            {
                unit.AppendWire(_wire, buffer);
            }
            catch (Exception ex)
            {
                _wire.RemoveRange(wireCount, _wire.Count - wireCount);
                ReportUnitDropped(unit, ex);
            }
        }

        return _wire;
    }

    // Drops only the offending unit so a throwing serializer cannot kill the loop and discard the queue.
    private void ReportUnitDropped(SendUnit unit, Exception ex)
    {
        LogFailedToMaterializeUnit(ex);

        if (_backgroundErrorAggregator.HasSubscribers)
        {
            _backgroundErrorAggregator.Publish(new PublisherErrorEventArgs(ex,
                "Failed to serialize a queued message; the unit was dropped", unit.DroppedValues));
        }
    }

    /// <summary>
    ///     Disposes the just-sent units (returning any pooled buffers they own) and clears the internal batch so it
    ///     can be reused. The shared payload buffer is kept and rewound on the next flush.
    /// </summary>
    private void RecycleBatch()
    {
        var completed = _units.Count;
        foreach (var unit in _units)
        {
            unit.Dispose();
        }

        OnUnitsCompleted(completed);

        _units.Clear();
        _failed = null;

        _wire.Clear();
        if (_wire.Capacity > _config.BackgroundBatchSize * 4)
        {
            _wire.Capacity = _config.BackgroundBatchSize;
        }

        if (_payloadBuffer.Capacity > _payloadBufferCapacityLimit)
        {
            var replacement = new PooledBufferWriter(_payloadBufferBaselineCapacity);
            _payloadBuffer.Dispose();
            _payloadBuffer = replacement;
        }
    }

    private void DrainAndDispose()
    {
        var completed = 0;
        while (_reader.TryRead(out var unit))
        {
            unit.Dispose();
            completed++;
        }

        foreach (var unit in _units)
        {
            unit.Dispose();
            completed++;
        }

        if (completed > 0)
        {
            Volatile.Write(ref _discarded, 1);
        }

        OnUnitsCompleted(completed);
        _units.Clear();
        _failed = null;
        _wire.Clear();
        _payloadBuffer.Dispose();
    }

    private void OnUnitsCompleted(int count)
    {
        if (count <= 0)
        {
            return;
        }

        if (Interlocked.Add(ref _inFlight, -count) == 0)
        {
            Volatile.Read(ref _drainedSignal).TrySetResult();
        }
    }

    private static TaskCompletionSource CreateCompletedSignal()
    {
        var signal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        signal.SetResult();
        return signal;
    }

    /// <summary>
    ///     Sends the materialized wire batch, applying exponential-backoff retry when enabled to every failure but a
    ///     refusal no resend changes. On terminal failure the batch is published to the message-batch-failed event
    ///     (snapshotted, since the wire list is reused).
    /// </summary>
    private async Task SendWithRetry(List<Message> wire, CancellationToken ct)
    {
        if (!_config.EnableRetry)
        {
            try
            {
                await SendWithRecovery(wire, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Disposal cancellation, not a send failure; let the loop's cancellation handling take over.
                throw;
            }
            catch (VsrRequestOutcomeUnknownException ex)
            {
                // May already have committed - report it as its own type rather than folding it into the
                // generic failure path, so a subscriber can tell "not sent" from "possibly sent twice".
                LogFailedToSendBatch(ex, wire.Count);
                if (_messageBatchErrorAggregator.HasSubscribers)
                {
                    _messageBatchErrorAggregator.Publish(new MessageBatchFailedEventArgs(ex, SnapshotForFailure(wire)));
                }
            }
            catch (Exception ex)
            {
                LogFailedToSendBatch(ex, wire.Count);
                if (_messageBatchErrorAggregator.HasSubscribers)
                {
                    _messageBatchErrorAggregator.Publish(new MessageBatchFailedEventArgs(ex, SnapshotForFailure(wire)));
                }
            }

            return;
        }

        Exception? lastException = null;
        var delay = _config.InitialRetryDelay;

        var maxAttempts = Math.Max(1, _config.MaxRetryAttempts);
        var attemptsMade = 0;

        for (var attempt = 0; attempt < maxAttempts; attempt++)
        {
            attemptsMade = attempt + 1;
            try
            {
                await SendWithRecovery(wire, ct);
                return;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Disposal cancellation, not a send failure; without this the loop would spin through the
                // remaining attempts instantly and publish a misleading "failed after N attempts" event.
                throw;
            }
            catch (Exception ex) when (ex is VsrRequestOutcomeUnknownException or VsrLaneBlockedException)
            {
                // Unknown batches must not get a fresh identity. A blocker needs ownership-based recovery.
                LogFailedToSendBatch(ex, wire.Count);
                if (_messageBatchErrorAggregator.HasSubscribers)
                {
                    _messageBatchErrorAggregator.Publish(new MessageBatchFailedEventArgs(ex, SnapshotForFailure(wire),
                        attemptsMade));
                }

                return;
            }
            catch (IggyInvalidStatusCodeException ex) when (IsFinalRefusal(ex))
            {
                LogFailedToSendBatch(ex, wire.Count);
                if (_messageBatchErrorAggregator.HasSubscribers)
                {
                    _messageBatchErrorAggregator.Publish(new MessageBatchFailedEventArgs(ex, SnapshotForFailure(wire),
                        attemptsMade));
                }

                return;
            }
            catch (Exception ex)
            {
                lastException = ex;

                if (attempt < maxAttempts - 1 && !ct.IsCancellationRequested)
                {
                    LogRetryingBatch(ex, wire.Count, attemptsMade, maxAttempts,
                        delay.TotalMilliseconds);
                    await Task.Delay(delay, ct);

                    var nextDelayMs = delay.TotalMilliseconds * _config.RetryBackoffMultiplier;

                    if (double.IsInfinity(nextDelayMs) || double.IsNaN(nextDelayMs) ||
                        nextDelayMs > _config.MaxRetryDelay.TotalMilliseconds)
                    {
                        delay = _config.MaxRetryDelay;
                    }
                    else
                    {
                        delay = TimeSpan.FromMilliseconds(Math.Min(nextDelayMs, TimeSpan.MaxValue.TotalMilliseconds));
                    }

                    if (!await WaitUntilCanSendAsync(ct, _config.MaxRetryDelay))
                    {
                        break;
                    }
                }
            }
        }

        LogFailedToSendBatchAfterRetries(lastException!, wire.Count, attemptsMade);
        if (_messageBatchErrorAggregator.HasSubscribers)
        {
            _messageBatchErrorAggregator.Publish(new MessageBatchFailedEventArgs(lastException!,
                SnapshotForFailure(wire), attemptsMade));
        }
    }

    /// <summary>
    ///     A server verdict that every resend of the batch would get again: a shadow stream serves another
    ///     datacenter's topics and takes no writes.
    /// </summary>
    private static bool IsFinalRefusal(IggyInvalidStatusCodeException refusal)
    {
        return refusal is { FromServer: true, StatusCode: VsrError.SHADOW_STREAM_READ_ONLY };
    }

    private async Task SendWithRecovery(List<Message> wire, CancellationToken ct)
    {
        if (_client is TcpMessageStream tcp)
        {
            _uncertainOperations.RemoveWhere(operationId => !tcp.RetainsOperation(operationId));
        }

        try
        {
            while (true)
            {
                try
                {
                    await _client.SendMessagesAsync(_config.StreamId, _config.TopicId, _config.Partitioning, wire, ct);
                    return;
                }
                catch (VsrLaneBlockedException blocked) when (_uncertainOperations.Contains(blocked.OperationId))
                {
                    ct.ThrowIfCancellationRequested();
                    try
                    {
                        await _client.ResolveOperationAsync(blocked.OperationId,
                            TimeSpan.FromMilliseconds(OperationTimeoutMs), ct);
                    }
                    catch (VsrRequestOutcomeUnknownException)
                    {
                        ct.ThrowIfCancellationRequested();
                        throw blocked;
                    }
                    catch (Exception error) when (error is VsrOperationNotRetainedException
                        or IggyInvalidStatusCodeException { Committed: true })
                    {
                        // The lane is free either way. The client keeps a proved rejection for ResolveOperationAsync, so
                        // the receiver of the earlier batch-failed event can still read it.
                    }

                    _uncertainOperations.Remove(blocked.OperationId);
                    ct.ThrowIfCancellationRequested();
                }
            }
        }
        catch (VsrRequestOutcomeUnknownException error) when (error.OperationId is { } operationId)
        {
            _uncertainOperations.Add(operationId);
            throw;
        }
    }

    // Payloads point into pooled buffers recycled right after the flush; copy them so the fire-and-forget event stays safe.
    private static Message[] SnapshotForFailure(List<Message> wire)
    {
        var snapshot = new Message[wire.Count];
        for (var i = 0; i < wire.Count; i++)
        {
            var source = wire[i];
            try
            {
                snapshot[i] = new Message
                {
                    Header = source.Header,
                    Payload = source.Payload.ToArray(),
                    UserHeaders = source.UserHeaders,
                    RawUserHeaders = source.RawUserHeaders.IsEmpty ? default : source.RawUserHeaders.ToArray()
                };
            }
            catch (ObjectDisposedException)
            {
                // The payload memory is already gone (e.g. the caller disposed a rented batch it had handed over).
                // Keep the header so the event still ships instead of crashing the processor loop.
                snapshot[i] = new Message
                {
                    Header = source.Header,
                    Payload = default,
                    UserHeaders = source.UserHeaders
                };
            }
        }

        return snapshot;
    }

    private bool CanSend => _canSend;

    private async Task<bool> WaitUntilCanSendAsync(CancellationToken ct, TimeSpan? maxWait = null)
    {
        using var waitLimit = maxWait is { } limit && limit > TimeSpan.Zero
            ? CancellationTokenSource.CreateLinkedTokenSource(ct)
            : null;
        if (waitLimit is not null && maxWait is { } bound)
        {
            waitLimit.CancelAfter(bound);
        }

        var waitToken = waitLimit?.Token ?? ct;
        while (!CanSend)
        {
            if (Volatile.Read(ref _stopping) != 0 || ct.IsCancellationRequested)
            {
                return false;
            }

            if (Interlocked.Exchange(ref _loggedParked, 1) == 0)
            {
                LogClientIsDisconnected();
            }

            var signal = Volatile.Read(ref _connectionSignal);
            if (CanSend)
            {
                return true;
            }

            if (Volatile.Read(ref _stopping) != 0 || ct.IsCancellationRequested)
            {
                return false;
            }

            try
            {
                Volatile.Write(ref _waitingForConnection, 1);
                await signal.Task.WaitAsync(waitToken);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                return CanSend;
            }
            finally
            {
                Volatile.Write(ref _waitingForConnection, 0);
            }
        }

        return true;
    }

    private static TaskCompletionSource NewConnectionSignal()
    {
        return new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private void SignalConnectionStateChanged()
    {
        Interlocked.Exchange(ref _connectionSignal, NewConnectionSignal()).TrySetResult();
    }

    private Task ClientOnOnConnectionStateChanged(ConnectionStateChangedEventArgs e)
    {
        if (e.CurrentState == ConnectionState.Authenticated)
        {
            _canSend = true;
            Volatile.Write(ref _loggedParked, 0);
        }
        else if (e.PreviousState == ConnectionState.Authenticated)
        {
            _canSend = false;
            if (Interlocked.Exchange(ref _loggedParked, 1) == 0)
            {
                LogClientIsDisconnected();
            }
        }

        SignalConnectionStateChanged();
        return Task.CompletedTask;
    }
}
