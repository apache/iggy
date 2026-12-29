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

using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace Apache.Iggy.Utils;

internal class EventAggregator<T>
{
    private static readonly UnboundedChannelOptions UnboundedOptions = new()
    {
        SingleReader = true,
        SingleWriter = false,
        AllowSynchronousContinuations = false
    };

    private readonly List<Subscription> _subscribers = new();
    private readonly object _lock = new();
    private readonly ILogger<EventAggregator<T>> _logger;
    private readonly int? _maxBufferedItems;
    private readonly long _maxQueuedPayloadBytes;
    private readonly Func<T, long>? _measurePayloadBytes;
    private readonly Func<T, T>? _dropPayload;

    public EventAggregator(ILoggerFactory loggerFactory, int? maxBufferedItems = null,
        long maxQueuedPayloadBytes = 0, Func<T, long>? measurePayloadBytes = null, Func<T, T>? dropPayload = null)
    {
        _logger = loggerFactory.CreateLogger<EventAggregator<T>>();
        _maxBufferedItems = maxBufferedItems;
        _maxQueuedPayloadBytes = maxQueuedPayloadBytes;
        _measurePayloadBytes = measurePayloadBytes;
        _dropPayload = dropPayload;
    }

    // Lets publishers skip building event args (e.g. payload snapshots) when nobody is listening.
    public bool HasSubscribers
    {
        get
        {
            lock (_lock)
            {
                return _subscribers.Count > 0;
            }
        }
    }

    public void Subscribe(Func<T, Task> handler)
    {
        var channel = _maxBufferedItems is { } capacity
            ? Channel.CreateBounded<Envelope>(new BoundedChannelOptions(capacity)
            {
                SingleReader = true,
                SingleWriter = false,
                AllowSynchronousContinuations = false,
                FullMode = BoundedChannelFullMode.DropOldest
            })
            : Channel.CreateUnbounded<Envelope>(UnboundedOptions);
        var subscription = new Subscription(handler, channel);
        lock (_lock)
        {
            _subscribers.Add(subscription);
        }

        _ = Task.Run(() => PumpAsync(subscription));
    }

    public void Unsubscribe(Func<T, Task> handler)
    {
        Subscription? removed = null;
        lock (_lock)
        {
            var index = _subscribers.FindIndex(s => s.Handler == handler);
            if (index >= 0)
            {
                removed = _subscribers[index];
                _subscribers.RemoveAt(index);
            }
        }

        if (removed is not null)
        {
            removed.MarkRemoved();
            removed.Channel.Writer.TryComplete();
        }
    }

    public void Publish(T message)
    {
        if (message is null)
        {
            return;
        }

        var payloadBytes = _measurePayloadBytes is not null ? Math.Max(0, _measurePayloadBytes(message)) : 0;
        T? trimmed = default;
        var hasTrimmed = false;

        lock (_lock)
        {
            for (var i = 0; i < _subscribers.Count; i++)
            {
                var subscription = _subscribers[i];
                var item = message;
                var chargedBytes = payloadBytes;
                if (payloadBytes > 0 && _dropPayload is not null && _maxQueuedPayloadBytes > 0
                    && Interlocked.Read(ref subscription.QueuedPayloadBytes) + payloadBytes > _maxQueuedPayloadBytes)
                {
                    if (!hasTrimmed)
                    {
                        trimmed = _dropPayload(message);
                        hasTrimmed = true;
                    }
                    item = trimmed!;
                    chargedBytes = 0;
                }

                if (chargedBytes > 0)
                {
                    Interlocked.Add(ref subscription.QueuedPayloadBytes, chargedBytes);
                }

                if (!subscription.Channel.Writer.TryWrite(new Envelope(item, chargedBytes, null)) && chargedBytes > 0)
                {
                    Interlocked.Add(ref subscription.QueuedPayloadBytes, -chargedBytes);
                }
            }
        }
    }

    public void Clear()
    {
        List<Subscription> removed;
        lock (_lock)
        {
            if (_subscribers.Count == 0)
            {
                return;
            }

            removed = [.. _subscribers];
            _subscribers.Clear();
        }

        for (var i = 0; i < removed.Count; i++)
        {
            removed[i].MarkRemoved();
            removed[i].Channel.Writer.TryComplete();
        }
    }

    /// <summary>Waits until every event queued before this call has been processed by active subscribers.</summary>
    internal async Task DrainAsync(CancellationToken token = default)
    {
        List<Task>? barriers = null;
        lock (_lock)
        {
            for (var i = 0; i < _subscribers.Count; i++)
            {
                var barrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                if (_subscribers[i].Channel.Writer.TryWrite(new Envelope(default!, 0, barrier)))
                {
                    (barriers ??= []).Add(barrier.Task);
                }
            }
        }

        if (barriers is not null)
        {
            await Task.WhenAll(barriers).WaitAsync(token);
        }
    }

    private async Task PumpAsync(Subscription subscription)
    {
        try
        {
            await foreach (var envelope in subscription.Channel.Reader.ReadAllAsync())
            {
                if (envelope.PayloadBytes > 0)
                {
                    Interlocked.Add(ref subscription.QueuedPayloadBytes, -envelope.PayloadBytes);
                }

                if (envelope.Barrier is { } barrier)
                {
                    barrier.TrySetResult();
                    continue;
                }

                if (subscription.IsRemoved)
                {
                    break;
                }

                try
                {
                    await subscription.Handler(envelope.Message);
                }
                catch (Exception ex)
                {
                    try
                    {
                        _logger.LogError(ex, "Failed to process event of type {Type}", typeof(T).Name);
                    }
                    catch
                    {
                        // Ignore logger failures during teardown.
                    }
                }
            }
        }
        catch (Exception ex)
        {
            try
            {
                _logger.LogError(ex, "Failed to publish event of type {Type}", typeof(T).Name);
            }
            catch
            {
                // Ignore logger failures during teardown.
            }
        }
        finally
        {
            while (subscription.Channel.Reader.TryRead(out var remaining))
            {
                if (remaining.PayloadBytes > 0)
                {
                    Interlocked.Add(ref subscription.QueuedPayloadBytes, -remaining.PayloadBytes);
                }
                remaining.Barrier?.TrySetResult();
            }
        }
    }

    private readonly record struct Envelope(T Message, long PayloadBytes, TaskCompletionSource? Barrier);

    private sealed class Subscription(Func<T, Task> handler, Channel<Envelope> channel)
    {
        private int _removed;
        internal long QueuedPayloadBytes;

        public Func<T, Task> Handler { get; } = handler;
        public Channel<Envelope> Channel { get; } = channel;
        public bool IsRemoved => Volatile.Read(ref _removed) != 0;

        public void MarkRemoved() => Volatile.Write(ref _removed, 1);
    }
}
