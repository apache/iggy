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
    private static readonly UnboundedChannelOptions ChannelOptions = new()
    {
        SingleReader = true,
        SingleWriter = false,
        AllowSynchronousContinuations = false
    };

    private readonly List<Subscription> _subscribers = new();
    private readonly object _lock = new();
    private readonly ILogger<EventAggregator<T>> _logger;

    public EventAggregator(ILoggerFactory loggerFactory)
    {
        _logger = loggerFactory.CreateLogger<EventAggregator<T>>();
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
        var subscription = new Subscription(handler, Channel.CreateUnbounded<T>(ChannelOptions));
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

        removed?.Channel.Writer.TryComplete();
    }

    public void Publish(T message)
    {
        if (message is null)
        {
            return;
        }

        lock (_lock)
        {
            for (var i = 0; i < _subscribers.Count; i++)
            {
                _subscribers[i].Channel.Writer.TryWrite(message);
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
            removed[i].Channel.Writer.TryComplete();
        }
    }

    private async Task PumpAsync(Subscription subscription)
    {
        try
        {
            await foreach (var message in subscription.Channel.Reader.ReadAllAsync())
            {
                try
                {
                    await subscription.Handler(message);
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
    }

    private sealed class Subscription(Func<T, Task> handler, Channel<T> channel)
    {
        public Func<T, Task> Handler { get; } = handler;
        public Channel<T> Channel { get; } = channel;
    }
}
