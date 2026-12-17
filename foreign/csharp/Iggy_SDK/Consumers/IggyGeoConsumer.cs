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
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Kinds;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging;

namespace Apache.Iggy.Consumers;

/// <summary>
///     Reads a geo topic and its shadow topics as one consumer, through one consumer group name. Build one with
///     <see cref="IggyConsumerBuilder.WithShadows" />.
/// </summary>
/// <remarks>
///     <para>
///         A geo topic exists in each datacenter under the same stream and topic name. The messages written in another
///         datacenter are in a read-only shadow topic of the same name. Each topic is a separate log, with its own
///         group of that name, offsets and partition assignment, and commits as the <see cref="CommitPolicy" /> says.
///         Order holds within one origin and partition only.
///     </para>
///     <para>
///         The consumer takes turns between the topics that have messages. Every discovery interval it lists the
///         streams that the user may read, starts to read each new shadow topic and stops reading each one that is
///         gone. A shadow topic that it cannot open is reported once and tried again later.
///     </para>
///     <para>
///         An error that a reader retries, and an error of the search for shadow topics, reach the callbacks of
///         <see cref="SubscribeToErrorEvents" />. An error that ends the loop of an <see cref="IggyConsumer" />, such
///         as one that stops a partition, ends the loop here too, with a <see cref="GeoReadException" />. The next
///         loop reads on.
///     </para>
/// </remarks>
public sealed class IggyGeoConsumer : IAsyncDisposable
{
    /// <summary>
    ///     A shadow stream is named __shadow_{origin}_{stream}. The name is the only link from it to the stream that
    ///     it shadows.
    /// </summary>
    internal const string SHADOW_STREAM_PREFIX = "__shadow_";

    /// <summary>The wait before a shadow that keeps refusing is tried again grows to 2^4 discovery intervals.</summary>
    private const int MaxRefusalBackoffShift = 4;

    private readonly IGeoCatalog _catalog;
    private readonly TimeSpan _discoveryInterval;
    private readonly EventAggregator<GeoConsumerErrorEventArgs> _errorEvents;
    private readonly SemaphoreSlim _initialization = new(1, 1);
    private readonly ILogger<IggyGeoConsumer> _logger;

    /// <summary>
    ///     Ends at the start of the shutdown. It ends the searches, the checks and the waits for messages, and no
    ///     join, whose outcome would stay unknown.
    /// </summary>
    private readonly CancellationTokenSource _run = new();

    private readonly TaskCompletionSource _shutdown = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly GeoSources _sources;

    private readonly object _gate = new();
    private readonly Dictionary<string, RefusedShadow> _refused = [];
    private readonly HashSet<string> _joining = [];
    private readonly HashSet<string> _removing = [];
    private readonly List<GeoLog> _logs = [];

    /// <summary>Errors for the error events, published once the gate is free.</summary>
    private readonly List<GeoReadException> _unpublished = [];

    /// <summary>The failed shutdowns of topics once the shutdown of this consumer started.</summary>
    private readonly List<GeoReadException> _shutdownFailures = [];

    /// <summary>The joins and the shutdowns of topics, which the shutdown waits for.</summary>
    private readonly List<Task> _work = [];

    private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool _closing;
    private GeoLog? _lastHanded;

    /// <summary>The shadow streams of the latest listing.</summary>
    private HashSet<string> _listed = [];

    private bool _listingFailed;
    private GeoTopicNames _names;
    private int _receiving;
    private CancellationToken _shutdownToken;
    private bool _started;

    /// <summary>The index of the topic that gets the next turn.</summary>
    private int _turn;

    internal IggyGeoConsumer(string name, GeoSources sources, TimeSpan discoveryInterval, IGeoCatalog catalog,
        ILoggerFactory loggerFactory)
    {
        Name = name;
        _sources = sources;
        _discoveryInterval = discoveryInterval;
        _catalog = catalog;
        _logger = loggerFactory.CreateLogger<IggyGeoConsumer>();
        _errorEvents = new EventAggregator<GeoConsumerErrorEventArgs>(loggerFactory);
    }

    /// <summary>The name of the consumer group on each topic.</summary>
    public string Name { get; }

    /// <summary>The origins of the topics that the consumer reads now, the topic in this cluster first.</summary>
    public IReadOnlyList<GeoOrigin> Origins
    {
        get
        {
            lock (_gate)
            {
                return [.. _logs.Select(log => log.Origin)];
            }
        }
    }

    /// <summary>
    ///     Shuts the consumer down as <see cref="ShutdownAsync" /> does, and logs its error instead of throwing it.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        try
        {
            await ShutdownAsync();
        }
        catch (Exception error)
        {
            _logger.LogWarning(error, "Shutting the geo consumer down failed.");
        }
    }

    /// <summary>
    ///     Connects the client, checks the topic in this cluster, joins its group and starts to look for shadow
    ///     topics. It waits for the first listing of the streams, and for no join of a shadow topic.
    /// </summary>
    /// <exception cref="IggyInvalidStatusCodeException">
    ///     Status 2 (InvalidConfiguration) when the consumer reads the topic in this cluster and that is not a geo
    ///     topic, or its stream is a shadow stream.
    /// </exception>
    /// <exception cref="FeatureUnavailableException">The transport has no group assignment, such as HTTP.</exception>
    /// <exception cref="ObjectDisposedException">The consumer was shut down.</exception>
    public async Task InitAsync(CancellationToken token = default)
    {
        await _initialization.WaitAsync(token);
        try
        {
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_closing, this);
                if (_started)
                {
                    return;
                }
            }

            await StartAsync(token);
        }
        finally
        {
            _initialization.Release();
        }
    }

    /// <summary>
    ///     Receives messages one at a time, from the topics in turn. The stream ends once the consumer shuts down or
    ///     <paramref name="token" /> is canceled. With <see cref="CommitAfter.Processing" /> a message counts when this
    ///     stream advances, a later one starts, or the consumer shuts down.
    /// </summary>
    /// <exception cref="ConsumerNotInitializedException">InitAsync has not been called.</exception>
    /// <exception cref="InvalidOperationException">Another receive loop is active.</exception>
    /// <exception cref="GeoReadException">An error that ends the loop. A later loop reads on.</exception>
    public async IAsyncEnumerable<GeoReceivedMessage> ReceiveAsync(
        [EnumeratorCancellation] CancellationToken token = default)
    {
        lock (_gate)
        {
            if (!_started && !_closing)
            {
                throw new ConsumerNotInitializedException();
            }
        }

        if (Interlocked.CompareExchange(ref _receiving, 1, 0) != 0)
        {
            throw new InvalidOperationException("Only one receive loop may be active at a time.");
        }

        try
        {
            while (await NextAsync(token) is { } message)
            {
                yield return message;
            }
        }
        finally
        {
            Volatile.Write(ref _receiving, 0);
        }
    }

    /// <summary>
    ///     Stores the offset of a checkpoint in the topic that handed it over, as <see cref="IggyConsumer.CommitAsync" />
    ///     does.
    /// </summary>
    /// <exception cref="IggyInvalidStatusCodeException">
    ///     Status 3 (InvalidCommand) for a checkpoint of another consumer or of a shadow topic that is gone, and the
    ///     errors of the commit.
    /// </exception>
    public Task CommitAsync(GeoCheckpoint checkpoint, CancellationToken token = default)
    {
        return LogOf(checkpoint).Consumer.CommitAsync(checkpoint.Checkpoint, token);
    }

    /// <summary>
    ///     Counts a checkpoint in the topic that handed it over, as <see cref="IggyConsumer.Mark" /> does.
    /// </summary>
    /// <exception cref="IggyInvalidStatusCodeException">As <see cref="CommitAsync" />.</exception>
    public void Mark(GeoCheckpoint checkpoint)
    {
        LogOf(checkpoint).Consumer.Mark(checkpoint.Checkpoint);
    }

    /// <summary>
    ///     Sets the next read position of a partition in the topic of <paramref name="origin" />, as
    ///     <see cref="IggyConsumer.SeekAsync" /> does. Take the origin from the <see cref="GeoReadException" /> that
    ///     stopped the partition.
    /// </summary>
    /// <exception cref="IggyInvalidStatusCodeException">
    ///     Status 3 (InvalidCommand) when the consumer reads no topic of the origin, and the errors of the seek.
    /// </exception>
    public async Task SeekAsync(GeoOrigin origin, uint partitionId, PollingStrategy start,
        CancellationToken token = default)
    {
        GeoLog? log;
        lock (_gate)
        {
            log = _logs.Find(candidate => candidate.Origin == origin);
        }

        if (log is null)
        {
            throw VsrError.Exception(VsrError.INVALID_COMMAND, $"The consumer reads no topic of origin {origin}.");
        }

        await log.Consumer.SeekAsync(partitionId, start, token);
    }

    /// <summary>
    ///     Adds a callback for the errors that end no receive loop: a read error that the reader retries, a listing of
    ///     the streams that failed, a shadow topic that the consumer cannot open, and the failed shutdown of one that
    ///     is gone.
    /// </summary>
    public void SubscribeToErrorEvents(Func<GeoConsumerErrorEventArgs, Task> callback)
    {
        _errorEvents.Subscribe(callback);
    }

    /// <summary>Removes a callback of <see cref="SubscribeToErrorEvents" />.</summary>
    public void UnsubscribeFromErrorEvents(Func<GeoConsumerErrorEventArgs, Task> callback)
    {
        _errorEvents.Unsubscribe(callback);
    }

    /// <summary>
    ///     Shuts down the consumer of each topic, as <see cref="IggyConsumer.ShutdownAsync(CancellationToken)" /> does,
    ///     also of the shadow topics that still join or leave, then disposes a client that the builder created. Each
    ///     topic shuts down whatever the others return. The shutdown belongs to its first call, and a later call ends
    ///     as it does.
    /// </summary>
    /// <exception cref="GeoReadException">The first error, that of the topic in this cluster first.</exception>
    public async Task ShutdownAsync(CancellationToken token = default)
    {
        lock (_gate)
        {
            if (!_closing)
            {
                _closing = true;
                _shutdownToken = token;
                _ = ShutdownOnceAsync();
            }
        }

        await _shutdown.Task;
    }

    private async Task ShutdownOnceAsync()
    {
        // The caller holds the gate.
        await Task.Yield();
        await _run.CancelAsync();
        // An init that runs adds the topic in this cluster after its join.
        await _initialization.WaitAsync();
        _initialization.Release();
        lock (_gate)
        {
            foreach (var log in _logs)
            {
                _work.Add(ShutDownAsync(log.Origin, log.Stream, log.Consumer));
            }

            _logs.Clear();
            _lastHanded = null;
            Broadcast();
        }

        while (true)
        {
            Task[] work;
            lock (_gate)
            {
                work = [.. _work];
                _work.Clear();
            }

            if (work.Length == 0)
            {
                break;
            }

            await Task.WhenAll(work);
        }

        await _catalog.CloseAsync();
        _errorEvents.Clear();
        var first = _shutdownFailures.Find(failure => failure.Origin is { IsLocal: true })
                    ?? _shutdownFailures.FirstOrDefault();
        if (first is not null)
        {
            _shutdown.SetException(first);
        }
        else
        {
            _shutdown.SetResult();
        }
    }

    private async Task StartAsync(CancellationToken caller)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(caller, _run.Token);
        var token = cancellation.Token;
        await _catalog.ConnectAsync(token);
        GeoTopicNames names;
        if (_sources == GeoSources.ShadowsOnly)
        {
            names = await _catalog.FindNamesAsync(token);
        }
        else
        {
            var local = await _catalog.FindLocalAsync(token);
            names = local.Names;
            if (local.ShadowOrigin is not null)
            {
                throw VsrError.Exception(VsrError.INVALID_CONFIGURATION, $"Stream {names.Stream} is a shadow stream.");
            }

            if (!local.IsGeo)
            {
                throw VsrError.Exception(VsrError.INVALID_CONFIGURATION, $"Topic {names.Topic} is not a geo topic.");
            }
        }

        Found? found = null;
        if (_sources != GeoSources.LocalOnly)
        {
            found = await FindAsync(token);
            token.ThrowIfCancellationRequested();
        }

        var consumer = _sources == GeoSources.ShadowsOnly ? null : await _catalog.OpenLocalAsync(token);
        lock (_gate)
        {
            _started = true;
            _names = names;
            if (consumer is not null)
            {
                AddLog(GeoOrigin.Local, names, consumer);
            }
        }

        if (found is not null)
        {
            Apply(found);
            _ = DiscoverAsync();
        }
    }

    private async Task DiscoverAsync()
    {
        using var timer = new PeriodicTimer(_discoveryInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(_run.Token))
            {
                Apply(await FindAsync(_run.Token));
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task<Found> FindAsync(CancellationToken token)
    {
        try
        {
            var names = await _catalog.FindNamesAsync(token);
            return new Found(names, await _catalog.ListShadowStreamsAsync(token), null);
        }
        catch (Exception error)
        {
            return new Found(default, [], error);
        }
    }

    private void Apply(Found found)
    {
        lock (_gate)
        {
            if (_closing)
            {
                return;
            }

            if (found.Error is null)
            {
                _listingFailed = false;
                Follow(found.Names, found.Shadows);
            }
            else if (!_listingFailed)
            {
                _listingFailed = true;
                _logger.LogWarning(found.Error,
                    "The geo consumer {Consumer} cannot list the streams to find the shadow topics.", Name);
                _unpublished.Add(new GeoReadException(found.Error));
            }
        }

        Publish();
    }

    private void Follow(GeoTopicNames names, IReadOnlyList<ShadowStream> listed)
    {
        Rename(names);
        var shadows = listed
            .Where(shadow => shadow.Name == $"{SHADOW_STREAM_PREFIX}{shadow.Origin}_{names.Stream}")
            .ToList();
        _listed = [.. shadows.Select(shadow => shadow.Name)];
        foreach (var gone in _refused.Keys.Where(name => !_listed.Contains(name)).ToList())
        {
            _refused.Remove(gone);
        }

        var opened = new HashSet<string>();
        foreach (var log in _logs.Where(log => log.Origin.IsShadow).ToList())
        {
            if (!_listed.Contains(log.Stream))
            {
                Drop(log);
                continue;
            }

            opened.Add(log.Stream);
            // A reader that owns no partition never reads, so only a check finds that its topic is gone while another
            // topic keeps the shadow stream.
            if (!log.Checking)
            {
                log.Checking = true;
                _ = CheckAsync(log, log.Missing is not null);
            }
        }

        foreach (var shadow in shadows)
        {
            if (opened.Contains(shadow.Name) || _removing.Contains(shadow.Name) ||
                (_refused.TryGetValue(shadow.Name, out var refused) && Environment.TickCount64 < refused.RetryAt) ||
                !_joining.Add(shadow.Name))
            {
                continue;
            }

            AddWork(JoinAsync(shadow, names.Topic));
        }
    }

    /// <summary>
    ///     Keeps the names that a search found. They change when the caller named the stream or the topic by its id. A
    ///     shadow stream can hold the topic under both names, so each reader of the old name stops, and a later search
    ///     opens the new one.
    /// </summary>
    private void Rename(GeoTopicNames names)
    {
        if (names == _names)
        {
            return;
        }

        _names = names;
        foreach (var log in _logs.ToList())
        {
            if (log.Origin.IsLocal)
            {
                log.Stream = names.Stream;
            }
            else if (log.Topic != names.Topic)
            {
                Drop(log);
            }
        }
    }

    /// <summary>Opens the consumer of the topic in <paramref name="shadow" /> when the stream holds it.</summary>
    private async Task JoinAsync(ShadowStream shadow, string topic)
    {
        // The caller holds the gate.
        await Task.Yield();
        IGeoLogConsumer? consumer = null;
        Exception? failure = null;
        try
        {
            if (await _catalog.HoldsTopicAsync(shadow.Name, topic, _run.Token) && !_run.IsCancellationRequested)
            {
                consumer = await _catalog.OpenShadowAsync(shadow.Name, topic);
            }
        }
        catch (Exception error)
        {
            failure = error;
        }

        var origin = GeoOrigin.Shadow(shadow.Origin);
        lock (_gate)
        {
            _joining.Remove(shadow.Name);
            if (consumer is not null)
            {
                if (_closing || !_listed.Contains(shadow.Name) || topic != _names.Topic)
                {
                    Retire(origin, shadow.Name, consumer);
                }
                else
                {
                    _refused.Remove(shadow.Name);
                    AddLog(origin, new GeoTopicNames(shadow.Name, topic), consumer);
                }
            }
            else if (failure is not null && !_closing && !IsMissing(failure))
            {
                Refuse(shadow, failure);
            }
        }

        Publish();
    }

    /// <summary>
    ///     Reports the first refusal of <paramref name="shadow" />, and tries it again after a wait that grows with
    ///     each refusal.
    /// </summary>
    private void Refuse(ShadowStream shadow, Exception error)
    {
        if (!_refused.TryGetValue(shadow.Name, out var refused))
        {
            refused = new RefusedShadow();
            _refused[shadow.Name] = refused;
            _logger.LogWarning(error, "The geo consumer {Consumer} cannot read the shadow stream {Stream}.", Name,
                shadow.Name);
            _unpublished.Add(new GeoReadException(GeoOrigin.Shadow(shadow.Origin), shadow.Name, error));
        }

        var wait = _discoveryInterval * (1 << Math.Min(refused.Attempts, MaxRefusalBackoffShift));
        refused.RetryAt = Environment.TickCount64 + (long)wait.TotalMilliseconds;
        refused.Attempts++;
    }

    /// <summary>
    ///     Drops <paramref name="log" /> when its shadow stream no longer holds its topic. An error other than a missing
    ///     one counts as holding it. <paramref name="reports" /> says that a missing error waited for this check.
    /// </summary>
    private async Task CheckAsync(GeoLog log, bool reports)
    {
        // The caller holds the gate.
        await Task.Yield();
        bool holds;
        try
        {
            holds = await _catalog.HoldsTopicAsync(log.Stream, log.Topic, _run.Token);
        }
        catch (Exception error)
        {
            holds = !IsMissing(error);
        }

        lock (_gate)
        {
            log.Checking = false;
            if (_closing || !_logs.Contains(log))
            {
                return;
            }

            if (!holds)
            {
                Drop(log);
            }
            else if (reports && log.Missing is { } missing)
            {
                log.Missing = null;
                Report(log, missing);
                // The log can hold a message that waited for this check.
                Broadcast();
            }
        }

        Publish();
    }

    /// <summary>An error that the reader retries goes to the error events, any other one ends the receive loop.</summary>
    private void Report(GeoLog log, GeoReadException failure)
    {
        if (failure.ReadError is { IsRetried: true })
        {
            _unpublished.Add(failure);
        }
        else
        {
            log.Failure = failure;
        }
    }

    private void AddLog(GeoOrigin origin, GeoTopicNames names, IGeoLogConsumer consumer)
    {
        var log = new GeoLog(this, origin, names, consumer, CancellationTokenSource.CreateLinkedTokenSource(_run.Token));
        _logs.Add(log);
        _ = HoldAsync(log);
    }

    /// <summary>
    ///     Keeps one message of <paramref name="log" /> ready for the receive loop, and waits after it, or after an
    ///     error that ends the loop, until the loop needs more of the log.
    /// </summary>
    private async Task HoldAsync(GeoLog log)
    {
        // The caller holds the gate.
        await Task.Yield();
        var token = log.Stop.Token;
        while (!token.IsCancellationRequested)
        {
            GeoReadException? failure = null;
            try
            {
                if (!await log.Consumer.HoldAsync(token))
                {
                    return;
                }
            }
            catch (Exception error)
            {
                failure = new GeoReadException(log.Origin, log.Stream, error);
            }

            Task? refill = null;
            lock (_gate)
            {
                if (token.IsCancellationRequested)
                {
                    return;
                }

                if (failure is not { ReadError.IsRetried: true })
                {
                    log.Parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    refill = log.Parked.Task;
                }

                if (failure is null)
                {
                    log.Missing = null;
                }
                else if (log.Origin.IsShadow && IsMissing(failure.InnerException!))
                {
                    // A node that did not apply a new shadow yet answers not found too, so a check after the next
                    // search decides whether the shadow is gone.
                    log.Missing = failure;
                }
                else
                {
                    Report(log, failure);
                }

                Broadcast();
            }

            Publish();
            if (refill is not null)
            {
                await refill;
            }
        }
    }

    private async Task<GeoReceivedMessage?> NextAsync(CancellationToken token)
    {
        lock (_gate)
        {
            _lastHanded?.Consumer.CountProcessed();
            _lastHanded = null;
        }

        while (!token.IsCancellationRequested)
        {
            Task changed;
            lock (_gate)
            {
                if (_closing)
                {
                    return null;
                }

                if (Take() is { } message)
                {
                    return message;
                }

                changed = _changed.Task;
            }

            try
            {
                await changed.WaitAsync(token);
            }
            catch (OperationCanceledException)
            {
                return null;
            }
        }

        return null;
    }

    /// <summary>The next message or error of the topics in turn. Null when every topic came back empty.</summary>
    private GeoReceivedMessage? Take()
    {
        for (var step = 0; step < _logs.Count; step++)
        {
            var index = (_turn + step) % _logs.Count;
            var log = _logs[index];
            if (log.Parked is null || log.Missing is not null)
            {
                continue;
            }

            if (log.Failure is { } failure)
            {
                _turn = index + 1;
                log.Failure = null;
                log.Resume();
                throw failure;
            }

            if (!log.Consumer.TryTakeHeld(out var received))
            {
                log.Resume();
                continue;
            }

            _turn = index + 1;
            _lastHanded = log;
            return new GeoReceivedMessage
            {
                Origin = log.Origin,
                Message = received.Message,
                CurrentOffset = received.CurrentOffset,
                PartitionId = received.PartitionId,
                Context = received.Context,
                Checkpoint = new GeoCheckpoint(log, received.Checkpoint!)
            };
        }

        return null;
    }

    /// <summary>Stops reading a shadow whose stream or topic is gone or renamed.</summary>
    private void Drop(GeoLog log)
    {
        var index = _logs.IndexOf(log);
        _logs.RemoveAt(index);
        if (index < _turn)
        {
            _turn--;
        }

        if (_lastHanded == log)
        {
            _lastHanded = null;
        }

        log.Stop.Cancel();
        log.Resume();
        Retire(log.Origin, log.Stream, log.Consumer);
    }

    /// <summary>
    ///     Shuts down the consumer of a shadow stream, which is not joined again before this consumer left its group.
    /// </summary>
    private void Retire(GeoOrigin origin, string stream, IGeoLogConsumer consumer)
    {
        _logger.LogInformation("The geo consumer {Consumer} stops reading the shadow stream {Stream}.", Name, stream);
        _removing.Add(stream);
        AddWork(ShutDownAsync(origin, stream, consumer));
    }

    private async Task ShutDownAsync(GeoOrigin origin, string stream, IGeoLogConsumer consumer)
    {
        // The caller holds the gate.
        await Task.Yield();
        Exception? failure = null;
        try
        {
            await consumer.ShutdownAsync(_shutdownToken);
        }
        catch (Exception error)
        {
            failure = error;
        }

        lock (_gate)
        {
            _removing.Remove(stream);
            if (failure is not null)
            {
                _logger.LogWarning(failure, "The geo consumer {Consumer} failed to stop reading the stream {Stream}.",
                    Name, stream);
                (_closing ? _shutdownFailures : _unpublished).Add(new GeoReadException(origin, stream, failure));
            }
        }

        Publish();
    }

    private void AddWork(Task work)
    {
        _work.RemoveAll(task => task.IsCompleted);
        _work.Add(work);
    }

    private GeoLog LogOf(GeoCheckpoint checkpoint)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);
        lock (_gate)
        {
            return checkpoint.Log.Owner == this && _logs.Contains(checkpoint.Log)
                ? checkpoint.Log
                : throw VsrError.Exception(VsrError.INVALID_COMMAND,
                    "The checkpoint belongs to another consumer or to a topic that this one no longer reads.");
        }
    }

    private void Broadcast()
    {
        _changed.SetResult();
        _changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    /// <summary>Hands the collected errors to the callbacks, which run outside the gate.</summary>
    private void Publish()
    {
        List<GeoReadException> errors;
        lock (_gate)
        {
            errors = [.. _unpublished];
            _unpublished.Clear();
        }

        foreach (var error in errors)
        {
            _errorEvents.Publish(new GeoConsumerErrorEventArgs(error));
        }
    }

    /// <summary>Whether an error says that the stream or the topic of a log does not exist.</summary>
    private static bool IsMissing(Exception error)
    {
        return (error is ReadException ? error.InnerException : error) is IggyInvalidStatusCodeException
        {
            StatusCode: VsrError.STREAM_ID_NOT_FOUND or VsrError.STREAM_NAME_NOT_FOUND
                or VsrError.TOPIC_ID_NOT_FOUND or VsrError.TOPIC_NAME_NOT_FOUND
        };
    }

    private sealed record Found(GeoTopicNames Names, IReadOnlyList<ShadowStream> Shadows, Exception? Error);

    private sealed class RefusedShadow
    {
        internal int Attempts;
        internal long RetryAt;
    }
}

/// <summary>One topic that a geo consumer reads. The gate of the consumer guards what changes.</summary>
internal sealed class GeoLog(
    IggyGeoConsumer owner,
    GeoOrigin origin,
    GeoTopicNames names,
    IGeoLogConsumer consumer,
    CancellationTokenSource stop)
{
    internal readonly IGeoLogConsumer Consumer = consumer;
    internal readonly GeoOrigin Origin = origin;
    internal readonly IggyGeoConsumer Owner = owner;
    internal readonly CancellationTokenSource Stop = stop;
    internal readonly string Topic = names.Topic;

    internal bool Checking;

    /// <summary>An error that ends the next receive loop.</summary>
    internal GeoReadException? Failure;

    /// <summary>
    ///     The error of a shadow whose stream or topic was missing. A check after the next search drops the log or
    ///     reports the error.
    /// </summary>
    internal GeoReadException? Missing;

    /// <summary>Set while the log waits, with a message or an error, until the receive loop needs more of it.</summary>
    internal TaskCompletionSource? Parked;

    /// <summary>The stream that the log was opened under. The one of the topic in this cluster follows a rename.</summary>
    internal string Stream = names.Stream;

    internal void Resume()
    {
        Parked?.TrySetResult();
        Parked = null;
    }
}
