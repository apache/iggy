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

using Apache.Iggy.Utils;
using Microsoft.Extensions.Logging.Abstractions;

namespace Apache.Iggy.Tests.UtilityTests;

public class EventAggregatorTests
{
    [Fact]
    public async Task Subscribe_ShouldExecuteCallback()
    {
        var executed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        var eventAggregator = new EventAggregator<string>(NullLoggerFactory.Instance);
        eventAggregator.Subscribe(e =>
        {
            executed.TrySetResult(e);
            return Task.CompletedTask;
        });

        eventAggregator.Publish("test");

        var executedEventValue = await executed.Task.WaitAsync(TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        Assert.Equal("test", executedEventValue);
    }

    [Fact]
    public async Task Subscribe_MultipleCallback_ShouldExecuteAll()
    {
        var executed1 = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var executed2 = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        var eventAggregator = new EventAggregator<string>(NullLoggerFactory.Instance);
        eventAggregator.Subscribe(e =>
        {
            executed1.TrySetResult(e);
            return Task.CompletedTask;
        });

        eventAggregator.Subscribe(e =>
        {
            executed2.TrySetResult(e);
            return Task.CompletedTask;
        });

        eventAggregator.Publish("test");

        var values = await Task.WhenAll(executed1.Task, executed2.Task)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal("test", values[0]);
        Assert.Equal("test", values[1]);
    }

    [Fact]
    public async Task Unsubscribe_ShouldNotExecuteCallback()
    {
        var executed = 0;
        var eventAggregator = new EventAggregator<string>(NullLoggerFactory.Instance);
        Func<string, Task> handler = _ =>
        {
            Interlocked.Increment(ref executed);
            return Task.CompletedTask;
        };

        eventAggregator.Subscribe(handler);
        Assert.True(eventAggregator.HasSubscribers);
        eventAggregator.Unsubscribe(handler);
        Assert.False(eventAggregator.HasSubscribers);

        eventAggregator.Publish("test");
        await eventAggregator.DrainAsync(TestContext.Current.CancellationToken);
        Assert.Equal(0, Volatile.Read(ref executed));
    }

    [Fact]
    public async Task Unsubscribe_WithQueuedEvents_ShouldSkipPendingMessages()
    {
        var token = TestContext.Current.CancellationToken;
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var eventAggregator = new EventAggregator<string>(NullLoggerFactory.Instance);
        Func<string, Task> handler = async e =>
        {
            Interlocked.Increment(ref calls);
            if (e == "first")
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
            }
        };

        eventAggregator.Subscribe(handler);
        eventAggregator.Publish("first");
        await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        eventAggregator.Publish("second");
        eventAggregator.Publish("third");

        eventAggregator.Unsubscribe(handler);
        releaseFirst.TrySetResult();

        await Task.Delay(50, token);
        Assert.Equal(1, Volatile.Read(ref calls));
    }

    [Fact]
    public void Unsubscribe_NotSubscribed_ShouldNotThrow()
    {
        var executed = false;
        var executedEventValue = string.Empty;

        var eventAggregator = new EventAggregator<string>(NullLoggerFactory.Instance);
        eventAggregator.Unsubscribe(e =>
        {
            executed = true;
            executedEventValue = e;
            return Task.CompletedTask;
        });

        Assert.False(executed);
        Assert.Equal(string.Empty, executedEventValue);
    }

    [Fact]
    public async Task Callback_WithException_ShouldNotThrow()
    {
        var executed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        var eventAggregator = new EventAggregator<string>(NullLoggerFactory.Instance);
        eventAggregator.Subscribe(e =>
        {
            executed.TrySetResult(e);
            return Task.CompletedTask;
        });

        eventAggregator.Subscribe(e => throw new Exception("Test exception"));

        eventAggregator.Publish("test");

        var executedEventValue = await executed.Task.WaitAsync(TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        Assert.Equal("test", executedEventValue);
    }

    [Fact]
    public async Task Publish_Should_Run_In_Background()
    {
        var executed = false;
        var executedEventValue = string.Empty;

        var eventAggregator = new EventAggregator<string>(NullLoggerFactory.Instance);
        eventAggregator.Subscribe(async e =>
        {
            await Task.Delay(400);
            executed = true;
            executedEventValue = e;
        });

        eventAggregator.Publish("test");

        await Task.Delay(200, TestContext.Current.CancellationToken);

        Assert.False(executed);
        Assert.Equal(string.Empty, executedEventValue);

        await Task.Delay(400, TestContext.Current.CancellationToken);
        Assert.True(executed);
        Assert.Equal("test", executedEventValue);
    }

    [Fact]
    public async Task Publish_AsyncHandler_ShouldFinishFirstBeforeStartingSecond()
    {
        var token = TestContext.Current.CancellationToken;
        var trace = new List<string>();
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var eventAggregator = new EventAggregator<string>(NullLoggerFactory.Instance);
        eventAggregator.Subscribe(async e =>
        {
            lock (trace)
            {
                trace.Add($"start:{e}");
            }

            if (e == "first")
            {
                firstStarted.TrySetResult();
                await releaseFirst.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
            }

            lock (trace)
            {
                trace.Add($"end:{e}");
            }

            if (e == "second")
            {
                secondFinished.TrySetResult();
            }
        });

        eventAggregator.Publish("first");
        await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        eventAggregator.Publish("second");

        Assert.False(secondFinished.Task.IsCompleted);
        releaseFirst.TrySetResult();

        await secondFinished.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        Assert.Equal(["start:first", "end:first", "start:second", "end:second"], trace);
    }
}
