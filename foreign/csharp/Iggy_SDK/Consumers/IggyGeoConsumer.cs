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

    /// <summary>A read stores the offset of its batch, so the topics read only while a receive loop waits.</summary>
    private readonly bool _onRead;

    /// <summary>
    ///     Ends at the start of the shutdown. It ends the searches, the checks and the waits for messages, and no
    ///     join, whose outcome would stay unknown.
    /// </summary>
    private readonly CancellationTokenSource _run = new();
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly TaskCompletionSource _shutdown = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly GeoSources _sources;

    private readonly object _gate = new();

    /// <summary>The shadow streams that refused, join or leave, by id, because a peer can rename a stream.</summary>
    private readonly Dictionary<uint, RefusedShadow> _refused = [];

    private readonly HashSet<uint> _joining = [];
    private readonly HashSet<uint> _removing = [];
    private readonly List<GeoLog> _logs = [];

    /// <summary>Errors for the error events, published once the gate is free.</summary>
    private readonly List<GeoReadException> _unpublished = [];

    /// <summary>The failed shutdowns of topics once the shutdown of this consumer started.</summary>
    private readonly List<GeoReadException> _shutdownFailures = [];

    /// <summary>The joins and the shutdowns of topics, which the shutdown waits for.</summary>
    private readonly List<Task> _work = [];

    private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool _closing;

    /// <summary>
    ///     The topic of the message that the application works on. When it is dropped, its shutdown waits for the next
    ///     message or the shutdown of this consumer, because the shutdown counts that message.
    /// </summary>
    private GeoLog? _lastHanded;

    /// <summary>The ids of the shadow streams of the latest listing.</summary>
    private Dictionary<uint, ShadowStream> _listed = [];

    private bool _listingFailed;
    private GeoTopicNames _names;
    private int _receiving;
    private bool _started;

    /// <summary>The index of the topic that gets the next turn.</summary>
    private int _turn;

    internal IggyGeoConsumer(string name, GeoSources sources, TimeSpan discoveryInterval, IGeoCatalog catalog,
        bool onRead, ILoggerFactory loggerFactory)
    {
        Name = name;
        _onRead = onRead;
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
    /// <exception cref="ObjectDisposedException">The underlying consumer or reader has been shut down.</exception>
    public Task CommitAsync(GeoCheckpoint checkpoint, CancellationToken token = default)
    {
        return ConsumerOf(checkpoint).CommitAsync(checkpoint.Checkpoint, token);
    }

    /// <summary>
    ///     Counts a checkpoint in the topic that handed it over, as <see cref="IggyConsumer.Mark" /> does.
    /// </summary>
    /// <exception cref="IggyInvalidStatusCodeException">As <see cref="CommitAsync" />.</exception>
    public void Mark(GeoCheckpoint checkpoint)
    {
        ConsumerOf(checkpoint).Mark(checkpoint.Checkpoint);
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
        var first = false;
        lock (_gate)
        {
            if (!_closing)
            {
                _closing = true;
                first = true;
            }
        }

        if (first)
        {
            _ = ShutdownOnceAsync(token);
        }

        await _shutdown.Task;
    }

    private async Task ShutdownOnceAsync(CancellationToken token)
    {
        Exception? unexpected = null;
        CancellationTokenRegistration registration = default;
        try
        {
            await Task.Yield();
            if (token.IsCancellationRequested)
            {
                await _shutdownCts.CancelAsync();
            }
            else
            {
                registration = token.Register(static state =>
                {
                    try
                    {
                        ((CancellationTokenSource)state!).Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }, _shutdownCts);
            }

            await _run.CancelAsync();
            // An init that runs adds the topic in this cluster after its join.
            await _initialization.WaitAsync();
            _initialization.Release();
            lock (_gate)
            {
                foreach (var log in _logs)
                {
                    log.Parked?.TrySetResult(null);
                    _work.Add(ShutDownAsync(log));
                }

                if (_lastHanded is { Dropped: true } dropped)
                {
                    _work.Add(ShutDownAsync(dropped));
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

                try
                {
                    await Task.WhenAll(work);
                }
                catch (Exception error)
                {
                    unexpected ??= error;
                }
            }
        }
        catch (Exception error)
        {
            unexpected ??= error;
        }
        finally
        {
            try
            {
                await _catalog.CloseAsync();
            }
            catch (Exception error)
            {
                unexpected ??= error;
            }

            try
            {
                _errorEvents.Clear();
            }
            catch (Exception error)
            {
                unexpected ??= error;
            }

            await registration.DisposeAsync();
            _shutdownCts.Dispose();
            _run.Dispose();

            Exception? first;
            lock (_gate)
            {
                first = _shutdownFailures.Find(failure => failure.Origin is { IsLocal: true })
                        ?? _shutdownFailures.FirstOrDefault();
            }

            var result = first ?? unexpected;
            if (result is not null)
            {
                _shutdown.TrySetException(result);
            }
            else
            {
                _shutdown.TrySetResult();
            }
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
                AddLog(new GeoLog(GeoOrigin.Local, names, null, default, consumer));
            }
        }

        if (found is not null)
        {
            Apply(found);
            var discoverToken = _run.Token;
            lock (_gate)
            {
                if (!_closing)
                {
                    AddWork(DiscoverAsync(discoverToken));
                }
            }
        }
    }

    private async Task DiscoverAsync(CancellationToken token)
    {
        using var timer = new PeriodicTimer(_discoveryInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(token))
            {
                Apply(await FindAsync(token));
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
        var firstFailure = false;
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
                firstFailure = true;
                _unpublished.Add(new GeoReadException(found.Error));
            }
        }

        Publish();
        if (firstFailure)
        {
            _logger.LogWarning(found.Error,
                "The geo consumer {Consumer} cannot list the streams to find the shadow topics.", Name);
        }
    }

    private void Follow(GeoTopicNames names, IReadOnlyList<ShadowStream> listed)
    {
        Rename(names);
        var shadows = listed
            .Where(shadow => shadow.Name == $"{SHADOW_STREAM_PREFIX}{shadow.Origin}_{names.Stream}")
            .ToList();
        _listed = shadows.ToDictionary(shadow => shadow.Id);
        // Another origin can take the id of a refused stream between two searches, and its refusals count anew.
        foreach (var stale in _refused
                     .Where(entry => !_listed.TryGetValue(entry.Key, out var shadow) || shadow != entry.Value.Shadow)
                     .Select(entry => entry.Key)
                     .ToList())
        {
            _refused.Remove(stale);
        }

        var opened = new HashSet<uint>();
        foreach (var log in _logs.ToList())
        {
            if (log.StreamId is not { } streamId)
            {
                continue;
            }

            // The rejoin check of the reader knows the stream by the name that it opened, so a renamed stream needs a
            // new reader.
            if (!_listed.TryGetValue(streamId, out var shadow) || shadow.Origin != log.Origin.Name ||
                shadow.Name != log.Stream)
            {
                Drop(log);
                continue;
            }

            opened.Add(streamId);
            // A reader that owns no partition never reads, so only a check finds that its topic is gone while another
            // topic keeps the shadow stream.
            if (!log.Checking)
            {
                log.Checking = true;
                _ = CheckAsync(log, shadow, log.Missing is not null);
            }
        }

        foreach (var shadow in shadows)
        {
            if (opened.Contains(shadow.Id) || _removing.Contains(shadow.Id) ||
                (_refused.TryGetValue(shadow.Id, out var refused) && Environment.TickCount64 < refused.RetryAt) ||
                !_joining.Add(shadow.Id))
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
        GeoLog? log = null;
        Exception? failure = null;
        var replaced = false;
        try
        {
            if (await _catalog.FindTopicAsync(shadow, topic, _run.Token) is { } found &&
                !_run.IsCancellationRequested)
            {
                var consumer = await _catalog.OpenShadowAsync(shadow, topic, found);
                log = new GeoLog(GeoOrigin.Shadow(shadow.Origin), new GeoTopicNames(shadow.Name, topic), shadow.Id,
                    found, consumer);
                // Another stream or topic can have taken the id before the consumer joined.
                replaced = true;
                replaced = await _catalog.FindTopicAsync(shadow, topic, _run.Token) != found;
            }
        }
        catch (Exception error)
        {
            failure = error;
        }

        var firstRefusal = false;
        lock (_gate)
        {
            _joining.Remove(shadow.Id);
            // A search during the join can have found the stream or the topic renamed, or another stream under the id.
            var current = _listed.TryGetValue(shadow.Id, out var listed) && listed == shadow && topic == _names.Topic;
            if (log is not null)
            {
                if (replaced || _closing || !current)
                {
                    Retire(log);
                }
                else
                {
                    _refused.Remove(shadow.Id);
                    AddLog(log);
                }
            }

            if (failure is not null && current && !_closing && !IsMissing(failure))
            {
                firstRefusal = Refuse(shadow, failure);
            }
        }

        Publish();
        if (firstRefusal)
        {
            _logger.LogWarning(failure, "The geo consumer {Consumer} cannot read the shadow stream {Stream}.", Name,
                shadow.Name);
        }
    }

    /// <summary>
    ///     Reports the first refusal of <paramref name="shadow" />, and tries it again after a wait that grows with
    ///     each refusal.
    /// </summary>
    private bool Refuse(ShadowStream shadow, Exception error)
    {
        if (!_refused.TryGetValue(shadow.Id, out var refused) || refused.Shadow != shadow)
        {
            refused = new RefusedShadow(shadow);
            _refused[shadow.Id] = refused;
            _unpublished.Add(new GeoReadException(GeoOrigin.Shadow(shadow.Origin), shadow.Name, error));
        }

        var wait = _discoveryInterval * (1 << Math.Min(refused.Attempts, MaxRefusalBackoffShift));
        refused.RetryAt = Environment.TickCount64 + (long)wait.TotalMilliseconds;
        refused.Attempts++;
        return refused.Attempts == 1;
    }

    /// <summary>
    ///     Drops <paramref name="log" /> when its shadow stream no longer holds its topic, or holds another one under
    ///     its name, which has no group of this consumer. An error other than a missing one counts as holding it. <paramref name="reports" /> says that a missing error waited for this check.
    /// </summary>
    private async Task CheckAsync(GeoLog log, ShadowStream shadow, bool reports)
    {
        // The caller holds the gate.
        await Task.Yield();
        bool holds;
        try
        {
            holds = await _catalog.FindTopicAsync(shadow, log.Topic, _run.Token) == log.ShadowTopic;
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

    private void AddLog(GeoLog log)
    {
        log.Stop = CancellationTokenSource.CreateLinkedTokenSource(_run.Token);
        _logs.Add(log);
        _ = HoldAsync(log, log.Park());
        Resume(log);
        // A receive loop that waits demands messages of a new topic too.
        Broadcast();
    }

    /// <summary>
    ///     Keeps one message of <paramref name="log" /> ready for the receive loop. Before each wait for messages, and
    ///     after a message or an error that ends the loop, it waits until the loop needs more of the log.
    /// </summary>
    private async Task HoldAsync(GeoLog log, Task<CancellationTokenSource?>? refill)
    {
        // The caller holds the gate.
        await Task.Yield();
        var stopped = log.Stop!.Token;
        CancellationTokenSource? demand = null;
        while (true)
        {
            if (refill is not null)
            {
                demand = await refill;
                refill = null;
            }

            if (stopped.IsCancellationRequested)
            {
                break;
            }

            var held = false;
            GeoReadException? failure = null;
            try
            {
                // A pause can cancel the demand before this wait starts, and a reader that reads on demand would
                // still hold a message that arrived meanwhile.
                if (demand is not { IsCancellationRequested: true })
                {
                    held = await log.Consumer.HoldAsync(demand?.Token ?? stopped);
                }
            }
            catch (Exception error)
            {
                failure = new GeoReadException(log.Origin, log.Stream, error);
            }

            if (stopped.IsCancellationRequested ||
                (!held && failure is null && demand is not { IsCancellationRequested: true }))
            {
                break;
            }

            lock (_gate)
            {
                // Nobody resumes a log that parks after its drop.
                if (log.Dropped || _closing)
                {
                    break;
                }

                if (failure is not { ReadError.IsRetried: true })
                {
                    refill = log.Park();
                }

                if (held)
                {
                    log.Missing = null;
                }
                else if (failure is not null && log.Origin.IsShadow && IsMissing(failure.InnerException!))
                {
                    // A node that did not apply a new shadow yet answers not found too, so a check after the next
                    // search decides whether the shadow is gone.
                    log.Missing = failure;
                }
                else if (failure is not null)
                {
                    Report(log, failure);
                }

                Broadcast();
            }

            Publish();
            if (refill is not null)
            {
                await EndDemandAsync(log, demand);
                demand = null;
            }
        }

        await EndDemandAsync(log, demand);
        lock (_gate)
        {
            log.Stop.Dispose();
            log.Stop = null;
        }
    }

    /// <summary>Disposes the demand of a wait that ended, after a <see cref="Pause" /> that still cancels it.</summary>
    private async Task EndDemandAsync(GeoLog log, CancellationTokenSource? demand)
    {
        if (demand is null)
        {
            return;
        }

        Task? pausing;
        lock (_gate)
        {
            pausing = log.Pausing;
            log.Pausing = null;
            if (log.Demand == demand)
            {
                log.Demand = null;
            }
        }

        if (pausing is not null)
        {
            await pausing;
        }

        demand.Dispose();
        lock (_gate)
        {
            // A receive loop can have skipped this log, whose last demand had not ended.
            Broadcast();
        }
    }

    /// <summary>
    ///     Lets a log that waits for the receive loop read on. One whose reads store offsets waits on until
    ///     <see cref="Demand" />.
    /// </summary>
    private void Resume(GeoLog log)
    {
        if (!_onRead)
        {
            log.Parked?.TrySetResult(null);
            log.Parked = null;
        }
    }

    /// <summary>Lets every log whose reads store offsets read until <see cref="Pause" />.</summary>
    private void Demand()
    {
        if (!_onRead)
        {
            return;
        }

        foreach (var log in _logs)
        {
            // A log parks a moment before it ends its last demand.
            if (log is { Parked: { } parked, Missing: null, Demand: null, Pausing: null, Stop: { } stop })
            {
                log.Demand = CancellationTokenSource.CreateLinkedTokenSource(stop.Token);
                log.Parked = null;
                parked.TrySetResult(log.Demand);
            }
        }
    }

    /// <summary>
    ///     Ends the waits that <see cref="Demand" /> started. Otherwise a read could store offsets after the receive
    ///     loop got its message. Returns the cancels, which the caller awaits outside the gate.
    /// </summary>
    private List<Task> Pause()
    {
        var pausing = new List<Task>();
        foreach (var log in _logs)
        {
            if (log.Demand is { } demand)
            {
                log.Demand = null;
                log.Pausing = demand.CancelAsync();
                pausing.Add(log.Pausing);
            }
        }

        return pausing;
    }

    private async ValueTask<GeoReceivedMessage?> NextAsync(CancellationToken token)
    {
        Task changed;
        // No demand of an earlier call is left, so a message that a topic holds already needs no pause.
        lock (_gate)
        {
            var last = _lastHanded;
            _lastHanded = null;
            last?.Consumer.CountProcessed();
            if (last is { Dropped: true })
            {
                Retire(last);
            }

            if (_closing || token.IsCancellationRequested)
            {
                return null;
            }

            if (Take() is { } message)
            {
                return message;
            }

            Demand();
            changed = _changed.Task;
        }

        try
        {
            while (true)
            {
                await changed.WaitAsync(token);
                lock (_gate)
                {
                    if (_closing || token.IsCancellationRequested)
                    {
                        return null;
                    }

                    if (Take() is { } message)
                    {
                        return message;
                    }

                    Demand();
                    changed = _changed.Task;
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        finally
        {
            if (_onRead)
            {
                List<Task> pausing;
                lock (_gate)
                {
                    pausing = Pause();
                }

                // A reader sees the cancel through a linked token, whose callback runs only after CancelAsync
                // returns. Until then an idle reader could fetch again and store the offsets of messages that the
                // application never got.
                await Task.WhenAll(pausing);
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
                Resume(log);
                throw failure;
            }

            if (!log.Consumer.TryTakeHeld(log.Origin, log.Token, out var message))
            {
                Resume(log);
                continue;
            }

            _turn = index + 1;
            _lastHanded = log;
            return message;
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

        log.Dropped = true;
        log.Stop?.Cancel();
        log.Parked?.TrySetResult(null);
        log.Parked = null;
        if (_lastHanded != log)
        {
            Retire(log);
        }
        else if (log.StreamId is { } streamId)
        {
            _removing.Add(streamId);
        }
    }

    /// <summary>
    ///     Shuts down the consumer of a shadow stream, which is not joined again before this consumer left its group.
    /// </summary>
    private void Retire(GeoLog log)
    {
        if (log.StreamId is { } streamId)
        {
            _removing.Add(streamId);
        }

        AddWork(ShutDownAsync(log));
    }

    private async Task ShutDownAsync(GeoLog log)
    {
        // The caller holds the gate.
        await Task.Yield();
        Exception? failure = null;
        try
        {
            await log.Consumer.ShutdownAsync(_shutdownCts.Token);
        }
        catch (Exception error)
        {
            failure = error;
        }

        bool retired;
        lock (_gate)
        {
            retired = log.StreamId is { } streamId && _removing.Remove(streamId);

            if (failure is not null)
            {
                (_closing ? _shutdownFailures : _unpublished).Add(
                    new GeoReadException(log.Origin, log.Stream, failure));
            }
        }

        if (retired)
        {
            _logger.LogInformation("The geo consumer {Consumer} stops reading the shadow stream {Stream}.", Name,
                log.Stream);
        }

        if (failure is not null)
        {
            _logger.LogWarning(failure, "The geo consumer {Consumer} failed to stop reading the stream {Stream}.",
                Name, log.Stream);
        }

        Publish();
    }

    private void AddWork(Task work)
    {
        _work.RemoveAll(task => task.IsCompletedSuccessfully);
        _work.Add(work);
    }

    private IGeoLogConsumer ConsumerOf(GeoCheckpoint checkpoint)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);
        lock (_gate)
        {
            // A dropped topic still takes the checkpoint of the message that the application works on.
            var log = _lastHanded?.Token == checkpoint.Log
                ? _lastHanded
                : _logs.Find(candidate => candidate.Token == checkpoint.Log);
            return log?.Consumer ?? throw VsrError.Exception(VsrError.INVALID_COMMAND,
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
            if (_unpublished.Count == 0)
            {
                return;
            }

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

    /// <summary>The stream that refused, by its name and origin too, because another origin can reuse its id.</summary>
    private sealed class RefusedShadow(ShadowStream shadow)
    {
        internal readonly ShadowStream Shadow = shadow;
        internal int Attempts;
        internal long RetryAt;
    }
}

/// <summary>
///     One topic that a geo consumer reads. The gate of the consumer guards what changes.
///     <paramref name="streamId" /> and <paramref name="shadowTopic" /> are set for a shadow.
/// </summary>
internal sealed class GeoLog(
    GeoOrigin origin,
    GeoTopicNames names,
    uint? streamId,
    ShadowTopic shadowTopic,
    IGeoLogConsumer consumer)
{
    internal readonly IGeoLogConsumer Consumer = consumer;
    internal readonly GeoOrigin Origin = origin;
    internal readonly ShadowTopic ShadowTopic = shadowTopic;
    internal readonly uint? StreamId = streamId;

    /// <summary>The identity of the log, which a checkpoint refers to without keeping the consumer alive.</summary>
    internal readonly object Token = new();

    internal readonly string Topic = names.Topic;

    internal bool Checking;

    /// <summary>Ends the wait for messages of a log whose reads store offsets.</summary>
    internal CancellationTokenSource? Demand;

    internal bool Dropped;

    /// <summary>An error that ends the next receive loop.</summary>
    internal GeoReadException? Failure;

    /// <summary>
    ///     The error of a shadow whose stream or topic was missing. A check after the next search drops the log or
    ///     reports the error.
    /// </summary>
    internal GeoReadException? Missing;

    /// <summary>
    ///     Set while the log waits, with a message, an error or nothing, until the receive loop needs more of it.
    /// </summary>
    internal TaskCompletionSource<CancellationTokenSource?>? Parked;

    /// <summary>The cancel of the last demand, until the log ended it.</summary>
    internal Task? Pausing;

    /// <summary>Ends the reading of the log. Null once that ended.</summary>
    internal CancellationTokenSource? Stop;

    /// <summary>The name of the stream. That of the stream of the consumer follows a rename.</summary>
    internal string Stream = names.Stream;

    internal Task<CancellationTokenSource?> Park()
    {
        Parked = new TaskCompletionSource<CancellationTokenSource?>(TaskCreationOptions.RunContinuationsAsynchronously);
        return Parked.Task;
    }
}
