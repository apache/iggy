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

using System.Diagnostics.CodeAnalysis;
using System.Collections.Concurrent;
using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.Kinds;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Apache.Iggy.Tests.ConsumerTests;

/// <summary>A geo consumer reads the topic in its cluster and the shadow topics that its searches find.</summary>
public sealed class IggyGeoConsumerTests
{
    private static readonly TimeSpan Discovery = TimeSpan.FromMilliseconds(10);
    private static readonly TimeSpan PromptLimit = TimeSpan.FromSeconds(10);

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task given_two_topics_with_messages_when_receiving_should_take_turns()
    {
        var catalog = new FakeCatalog { Local = new FakeLog(0, 0, 0), Shadows = { ["dc-b"] = new FakeLog(1, 1, 1) } };
        await using var consumer = await StartAsync(catalog);
        await UntilAsync(() => consumer.Origins.Count == 2 && catalog.Local.Holds == 1 && catalog.Shadows["dc-b"].Holds == 1);
        // The topics hold their messages a moment before the consumer knows.
        await Task.Delay(Discovery, Token);

        var received = await ReceiveAsync(consumer, 6);

        Assert.Equal(["local", "dc-b", "local", "dc-b", "local", "dc-b"], received.Select(m => m.Origin.ToString()));
        Assert.All(received, message => Assert.Equal(message.Origin.IsShadow, message.PartitionId == 1));
    }

    [Theory]
    [InlineData(GeoSources.LocalOnly, "local")]
    [InlineData(GeoSources.ShadowsOnly, "dc-b")]
    public async Task given_one_kind_of_source_when_reading_should_open_only_its_topics(GeoSources sources, string origin)
    {
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = new FakeLog() } };
        await using var consumer = await StartAsync(catalog, sources);

        await UntilAsync(() => consumer.Origins.Count == 1);
        await Task.Delay(Discovery * 3, Token);

        Assert.Equal(origin, Assert.Single(consumer.Origins).ToString());
    }

    [Theory]
    [InlineData(false, null)]
    [InlineData(true, "dc-b")]
    public async Task given_a_topic_that_is_no_geo_topic_of_this_cluster_when_starting_should_refuse_it(bool geo,
        string? shadowOrigin)
    {
        var catalog = new FakeCatalog { IsGeo = geo, ShadowOrigin = shadowOrigin };
        await using var consumer = Create(catalog);

        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => consumer.InitAsync(Token));

        Assert.Equal(VsrError.INVALID_CONFIGURATION, error.StatusCode);
    }

    [Fact]
    public async Task given_a_shadow_that_appears_and_goes_away_when_reading_should_follow_it()
    {
        var shadow = new FakeLog(1);
        var catalog = new FakeCatalog();
        await using var consumer = await StartAsync(catalog);

        catalog.Shadows["dc-b"] = shadow;
        var message = Assert.Single(await ReceiveAsync(consumer, 1));
        Assert.Equal("dc-b", message.Origin.Name);

        catalog.Shadows.TryRemove("dc-b", out _);
        await UntilAsync(() => consumer.Origins.Count == 1);
        await consumer.CommitAsync(message.Checkpoint, Token);
        Assert.Equal(0, shadow.Shutdowns);
        catalog.Local.Push(0u);
        Assert.True(Assert.Single(await ReceiveAsync(consumer, 1)).Origin.IsLocal);
        await UntilAsync(() => shadow.Shutdowns == 1);
        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(
            () => consumer.CommitAsync(message.Checkpoint, Token));
        Assert.Equal(VsrError.INVALID_COMMAND, error.StatusCode);
    }

    [Fact]
    public async Task given_a_dropped_topic_with_the_last_message_when_shutting_down_should_shut_it_down()
    {
        var shadow = new FakeLog(1);
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = shadow } };
        await using var consumer = await StartAsync(catalog);
        await ReceiveAsync(consumer, 1);
        catalog.Shadows.TryRemove("dc-b", out _);
        await UntilAsync(() => consumer.Origins.Count == 1);

        await consumer.ShutdownAsync(Token);

        Assert.Equal(1, shadow.Shutdowns);
    }

    [Fact]
    public async Task given_a_topic_that_returned_under_its_name_when_searching_should_open_it_again()
    {
        var old = new FakeLog();
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = old } };
        await using var consumer = await StartAsync(catalog);
        await UntilAsync(() => consumer.Origins.Count == 2);

        catalog.Shadows["dc-b"] = new FakeLog(1);
        catalog.CreatedAt = DateTimeOffset.UnixEpoch;

        Assert.True(Assert.Single(await ReceiveAsync(consumer, 1)).Origin.IsShadow);
        Assert.Equal(1, old.Shutdowns);
    }

    [Fact]
    public async Task given_reads_that_store_offsets_when_no_loop_waits_should_not_read()
    {
        var shadow = new FakeLog(1);
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = shadow } };
        await using var consumer = await StartAsync(catalog, onRead: true);
        await UntilAsync(() => consumer.Origins.Count == 2);
        await Task.Delay(Discovery * 3, Token);
        Assert.Equal(0, shadow.Holds);

        Assert.True(Assert.Single(await ReceiveAsync(consumer, 1)).Origin.IsShadow);

        // Wait until both idle readers are blocked before delivering, so local's wait is deterministically canceled.
        var receive = ReceiveAsync(consumer, 1);
        await UntilAsync(() => catalog.Local.Waiting == 1 && shadow.Waiting == 1);
        shadow.Push(1u);
        Assert.True(Assert.Single(await receive).Origin.IsShadow);
        await UntilAsync(() => catalog.Local.Canceled >= 1);

        catalog.Local.Push(0u);
        await Task.Delay(Discovery * 3, Token);
        Assert.Equal(0, catalog.Local.Holds);

        Assert.True(Assert.Single(await ReceiveAsync(consumer, 1)).Origin.IsLocal);
    }

    [Fact]
    public async Task given_reads_that_store_offsets_when_a_loop_gets_a_message_should_stop_the_idle_readers_first()
    {
        var local = new FakeLog { CancelLag = TimeSpan.FromMilliseconds(300) };
        var shadow = new FakeLog();
        var catalog = new FakeCatalog { Local = local, Shadows = { ["dc-b"] = shadow } };
        await using var consumer = await StartAsync(catalog, onRead: true);
        await UntilAsync(() => consumer.Origins.Count == 2);

        var receive = ReceiveAsync(consumer, 1);
        await UntilAsync(() => local.Waiting == 1 && shadow.Waiting == 1);
        shadow.Push(1u);

        Assert.True(Assert.Single(await receive).Origin.IsShadow);
        local.Push(0u);
        await Task.Delay(Discovery * 3, Token);
        await UntilAsync(() => local.Canceled == 1);

        Assert.Equal(0, local.Holds);
        Assert.Equal(1, local.Canceled);
    }

    [Fact]
    public async Task given_a_refused_stream_id_that_another_origin_takes_when_searching_should_report_its_refusal()
    {
        var catalog = new FakeCatalog
        {
            Shadows = { ["dc-b"] = new FakeLog(1) },
            OpenError = new InvalidOperationException("refused")
        };
        var errors = new ConcurrentQueue<GeoReadException>();
        await using var consumer = await StartAsync(catalog, errors: errors);
        await UntilAsync(() => catalog.Opened >= 3);

        lock (catalog.ListGate)
        {
            catalog.Shadows.TryRemove("dc-b", out _);
            catalog.Shadows["dc-c"] = new FakeLog(2);
        }

        await UntilAsync(() => errors.Count == 2);
        Assert.Equal(["dc-b", "dc-c"], errors.Select(error => error.Origin?.Name));
    }

    [Fact]
    public async Task given_a_shadow_that_returns_when_its_old_consumer_still_leaves_should_join_after_it()
    {
        var old = new FakeLog { ShutdownRelease = new TaskCompletionSource() };
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = old } };
        await using var consumer = await StartAsync(catalog);
        await UntilAsync(() => consumer.Origins.Count == 2);
        catalog.Shadows.TryRemove("dc-b", out _);
        await UntilAsync(() => consumer.Origins.Count == 1);

        catalog.Shadows["dc-b"] = new FakeLog();
        await Task.Delay(Discovery * 3, Token);
        Assert.Equal(1, catalog.Opened);
        old.ShutdownRelease.SetResult();

        await UntilAsync(() => consumer.Origins.Count == 2);
    }

    [Fact]
    public async Task given_an_error_that_stops_a_partition_when_receiving_should_end_the_loop_and_name_its_topic()
    {
        var shadow = new FakeLog(new ReadException(3, new InvalidOperationException("gone")) { StopsPartition = true }, 3u);
        await using var consumer = await StartAsync(new FakeCatalog { Shadows = { ["dc-b"] = shadow } });

        var error = await Assert.ThrowsAsync<GeoReadException>(() => ReceiveAsync(consumer, 1));
        var message = Assert.Single(await ReceiveAsync(consumer, 1));

        Assert.Equal("dc-b", error.Origin?.Name);
        Assert.Equal("__shadow_dc-b_orders", error.Stream);
        Assert.Equal(3u, error.ReadError?.PartitionId);
        Assert.Equal(3u, message.PartitionId);
    }

    [Fact]
    public async Task given_an_error_that_the_reader_retries_when_receiving_should_publish_it_and_read_on()
    {
        var catalog = new FakeCatalog { Local = new FakeLog(new ReadException(0, new InvalidOperationException("retried")), 0u) };
        var errors = new ConcurrentQueue<GeoReadException>();
        await using var consumer = await StartAsync(catalog, errors: errors);

        Assert.Single(await ReceiveAsync(consumer, 1));

        await UntilAsync(() => errors.Count == 1);
        Assert.True(errors.Single().Origin?.IsLocal);
    }

    [Fact]
    public async Task given_a_shadow_that_cannot_open_when_reading_should_report_it_once_and_try_again()
    {
        var catalog = new FakeCatalog
        {
            Shadows = { ["dc-b"] = new FakeLog(1) },
            OpenError = new InvalidOperationException("refused")
        };
        var errors = new ConcurrentQueue<GeoReadException>();
        await using var consumer = await StartAsync(catalog, errors: errors);
        await UntilAsync(() => catalog.Opened >= 3);

        catalog.OpenError = null;

        Assert.True(Assert.Single(await ReceiveAsync(consumer, 1)).Origin.IsShadow);
        Assert.Equal("dc-b", Assert.Single(errors).Origin?.Name);
    }

    [Fact]
    public async Task given_a_listing_that_fails_when_searching_should_report_it_once_and_find_the_shadows_later()
    {
        var catalog = new FakeCatalog
        {
            Shadows = { ["dc-b"] = new FakeLog(1) },
            ListError = new InvalidOperationException("refused")
        };
        var errors = new ConcurrentQueue<GeoReadException>();
        await using var consumer = await StartAsync(catalog, errors: errors);
        await Task.Delay(Discovery * 3, Token);

        catalog.ListError = null;

        Assert.Single(await ReceiveAsync(consumer, 1));
        Assert.Null(Assert.Single(errors).Origin);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task given_a_shadow_whose_topic_is_gone_when_its_read_fails_should_drop_it_without_an_error(bool stops)
    {
        var shadow = new FakeLog();
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = shadow } };
        var errors = new ConcurrentQueue<GeoReadException>();
        await using var consumer = await StartAsync(catalog, errors: errors);
        await UntilAsync(() => consumer.Origins.Count == 2);

        catalog.TopicGone = true;
        shadow.Push(MissingTopic(stops));
        await UntilAsync(() => consumer.Origins.Count == 1);

        Assert.Empty(await ReceiveForAsync(consumer, Discovery * 3));
        Assert.Empty(errors);
    }

    [Fact]
    public async Task given_a_missing_error_when_the_shadow_still_holds_its_topic_should_report_it_and_read_on()
    {
        var shadow = new FakeLog(MissingTopic(true), 1u);
        await using var consumer = await StartAsync(new FakeCatalog { Shadows = { ["dc-b"] = shadow } });

        await Assert.ThrowsAsync<GeoReadException>(() => ReceiveAsync(consumer, 1));

        Assert.Single(await ReceiveAsync(consumer, 1));
    }

    [Fact]
    public async Task given_a_renamed_topic_when_searching_should_open_the_shadow_under_the_new_name()
    {
        var old = new FakeLog();
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = old } };
        await using var consumer = await StartAsync(catalog);
        await UntilAsync(() => consumer.Origins.Count == 2);

        catalog.Shadows["dc-b"] = new FakeLog(1);
        catalog.Topic = "invoices";

        Assert.Single(await ReceiveAsync(consumer, 1));
        Assert.Equal(1, old.Shutdowns);
    }

    [Fact]
    public async Task given_both_streams_renamed_when_searching_should_open_the_shadow_again_once_its_old_consumer_left()
    {
        var old = new FakeLog();
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = old } };
        await using var consumer = await StartAsync(catalog);
        await UntilAsync(() => consumer.Origins.Count == 2);

        var left = 0;
        catalog.OnOpen = () => left = old.Shutdowns;
        catalog.Shadows["dc-b"] = new FakeLog(1);
        catalog.Stream = "invoices";

        Assert.Single(await ReceiveAsync(consumer, 1));
        Assert.Equal((1, 2), (left, catalog.Opened));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task given_both_streams_renamed_during_a_join_when_it_ends_should_drop_it_without_an_error(bool refused)
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var catalog = new FakeCatalog
        {
            Shadows = { ["dc-b"] = new FakeLog(1) },
            OpenRelease = release.Task,
            OpenError = refused ? new InvalidOperationException("the old name is refused") : null
        };
        await using var consumer = await StartAsync(catalog);
        var errors = new ConcurrentQueue<Exception>();
        consumer.SubscribeToErrorEvents(args =>
        {
            errors.Enqueue(args.Error);
            return Task.CompletedTask;
        });
        await UntilAsync(() => catalog.Opened == 1);
        catalog.Shadows["dc-b"] = new FakeLog(2);
        catalog.OpenError = null;
        catalog.Stream = "invoices";
        var listings = catalog.Listings;
        await UntilAsync(() => catalog.Listings >= listings + 2);
        release.SetResult();

        var message = Assert.Single(await ReceiveAsync(consumer, 1));

        Assert.Equal(2u, message.PartitionId);
        Assert.Empty(errors);
    }

    [Fact]
    public async Task given_a_message_of_a_shadow_when_committing_should_use_the_topic_that_handed_it_over()
    {
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = new FakeLog(1) } };
        await using var consumer = await StartAsync(catalog);
        await using var other = await StartAsync(new FakeCatalog());
        var checkpoint = Assert.Single(await ReceiveAsync(consumer, 1)).Checkpoint;

        await consumer.CommitAsync(checkpoint, Token);
        consumer.Mark(checkpoint);

        Assert.Equal((0, 2), (catalog.Local.Commits, catalog.Shadows["dc-b"].Commits));
        Assert.Throws<IggyInvalidStatusCodeException>(() => other.Mark(checkpoint));
    }

    [Fact]
    public async Task given_a_received_message_when_the_loop_advances_should_count_only_that_one()
    {
        var catalog = new FakeCatalog { Local = new FakeLog(0, 0) };
        await using var consumer = await StartAsync(catalog);

        await ReceiveAsync(consumer, 1);
        Assert.Equal((1, 0), (catalog.Local.Handed, catalog.Local.Counted));
        await ReceiveAsync(consumer, 1);

        Assert.Equal((2, 1), (catalog.Local.Handed, catalog.Local.Counted));
    }

    [Fact]
    public async Task given_a_seek_that_drops_held_messages_when_receiving_should_read_on()
    {
        var shadow = new FakeLog(1, 1);
        await using var consumer = await StartAsync(new FakeCatalog { Shadows = { ["dc-b"] = shadow } });
        var origin = Assert.Single(await ReceiveAsync(consumer, 1)).Origin;

        await consumer.SeekAsync(origin, 1, PollingStrategy.Offset(0), Token);
        var next = ReceiveAsync(consumer, 1);
        await Task.Delay(Discovery, Token);
        shadow.Push(1u);

        Assert.Single(await next);
        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(
            () => consumer.SeekAsync(GeoOrigin.Shadow("dc-x"), 1, PollingStrategy.Next(), Token));
        Assert.Equal(VsrError.INVALID_COMMAND, error.StatusCode);
    }

    [Fact]
    public async Task given_topics_that_fail_to_shut_down_when_shutting_down_should_return_the_local_error_first()
    {
        var local = new FakeLog { ShutdownError = new InvalidOperationException("local failure") };
        var shadow = new FakeLog { ShutdownError = new InvalidOperationException("shadow failure") };
        var catalog = new FakeCatalog { Local = local, Shadows = { ["dc-b"] = shadow } };
        await using var consumer = await StartAsync(catalog);
        await UntilAsync(() => consumer.Origins.Count == 2);
        var receiving = ReceiveAsync(consumer, 1);

        var error = await Assert.ThrowsAsync<GeoReadException>(() => consumer.ShutdownAsync(Token));

        Assert.True(error.Origin?.IsLocal);
        Assert.Same(error, await Assert.ThrowsAsync<GeoReadException>(() => consumer.ShutdownAsync(Token)));
        Assert.Empty(await receiving);
        Assert.Equal((1, 1, true), (local.Shutdowns, shadow.Shutdowns, catalog.Closed));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => consumer.InitAsync(Token));
    }

    [Fact]
    public async Task given_a_stream_id_that_went_to_another_origin_when_joining_should_leave_it()
    {
        var old = new FakeLog(1);
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = old } };
        catalog.OnOpen = () =>
        {
            catalog.Shadows["dc-c"] = new FakeLog(2);
            catalog.Shadows.TryRemove("dc-b", out _);
        };
        await using var consumer = await StartAsync(catalog);

        var message = Assert.Single(await ReceiveAsync(consumer, 1));

        Assert.Equal(("dc-c", 1), (message.Origin.Name, old.Shutdowns));
    }

    [Fact]
    public void given_a_built_configuration_when_its_source_changes_should_keep_its_own()
    {
        var config = new IggyConsumerConfig { PollOptions = new PollOptions { Commit = CommitPolicy.Manual } };

        var copy = config.Copy();
        config.PollOptions = new PollOptions { Commit = CommitPolicy.OnRead };

        Assert.Equal(CommitMode.Manual, copy.PollOptions.Commit.Mode);
    }

    [Fact]
    public void given_a_configuration_that_names_no_group_when_building_should_refuse_it()
    {
        var client = Mock.Of<IIggyClient>();
        IggyConsumerBuilder Builder(Consumer consumer)
        {
            return IggyConsumerBuilder.Create(client, Identifier.String("orders"), Identifier.String("payments"), consumer);
        }

        Assert.Throws<InvalidOperationException>(() => Builder(Consumer.New(1)).WithPartitions(0).WithShadows().Build());
        Assert.Throws<InvalidOperationException>(
            () => Builder(Consumer.Group(1)).WithConsumerGroup("", false).WithShadows().Build());
        Assert.Throws<InvalidOperationException>(
            () => Builder(Consumer.Group("billing")).WithShadows().WithDiscoveryInterval(TimeSpan.Zero).Build());
        Assert.Throws<InvalidOperationException>(
            () => Builder(Consumer.Group("billing")).WithShadows().WithSources((GeoSources)7).Build());
        Assert.Throws<InvalidOperationException>(() => Builder(Consumer.Group("billing"))
            .WithPollingStrategy(PollingStrategy.Continuation(0, MessagePolling.Offset, 1, default)).WithShadows().Build());
        Assert.Throws<ArgumentException>(() => Builder(Consumer.Group(1)).WithConsumerGroup(new string('é', 128), false)
            .WithShadows().WithSources(GeoSources.ShadowsOnly).Build());
        Assert.Equal("billing", Builder(Consumer.Group("billing")).WithShadows().Build().Name);
    }

    [Fact]
    public async Task given_a_client_without_an_assignment_when_starting_should_refuse_it()
    {
        await using var consumer = IggyConsumerBuilder.Create(Mock.Of<IIggyClient>(), Identifier.String("orders"),
            Identifier.String("payments"), Consumer.Group("billing")).WithShadows().Build();

        await Assert.ThrowsAsync<FeatureUnavailableException>(() => consumer.InitAsync(Token));
    }

    private static ReadException MissingTopic(bool stops)
    {
        return new ReadException(0, VsrError.Exception(VsrError.TOPIC_NAME_NOT_FOUND, "missing")) { StopsPartition = stops };
    }

    private static IggyGeoConsumer Create(FakeCatalog catalog, GeoSources sources = GeoSources.Both,
        bool onRead = false)
    {
        return new IggyGeoConsumer("billing", sources, Discovery, catalog, onRead, NullLoggerFactory.Instance);
    }

    private static async Task<IggyGeoConsumer> StartAsync(FakeCatalog catalog, GeoSources sources = GeoSources.Both,
        ConcurrentQueue<GeoReadException>? errors = null, bool onRead = false)
    {
        var consumer = Create(catalog, sources, onRead);
        consumer.SubscribeToErrorEvents(args =>
        {
            errors?.Enqueue(args.Error);
            return Task.CompletedTask;
        });
        await consumer.InitAsync(Token);
        return consumer;
    }

    private static async Task<List<GeoReceivedMessage>> ReceiveAsync(IggyGeoConsumer consumer, int count)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        var messages = new List<GeoReceivedMessage>();
        await foreach (var message in consumer.ReceiveAsync(timeout.Token))
        {
            messages.Add(message);
            if (messages.Count == count)
            {
                break;
            }
        }

        Assert.False(timeout.IsCancellationRequested, "The messages did not arrive in time.");
        return messages;
    }

    private static async Task<List<GeoReceivedMessage>> ReceiveForAsync(IggyGeoConsumer consumer, TimeSpan time)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(time);
        var messages = new List<GeoReceivedMessage>();
        await foreach (var message in consumer.ReceiveAsync(timeout.Token))
        {
            messages.Add(message);
        }

        return messages;
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        while (!condition())
        {
            await Task.Delay(1, timeout.Token);
        }
    }

    /// <summary>The consumer of one topic: its items are partitions of messages, and errors.</summary>
    private sealed class FakeLog : IGeoLogConsumer
    {
        private readonly SemaphoreSlim _arrived = new(0);
        private readonly object _gate = new();
        private readonly Queue<object> _items = new();

        /// <summary>A hold found a message, and only then one is handed over.</summary>
        private bool _held;

        internal FakeLog(params object[] items)
        {
            foreach (var item in items)
            {
                Push(item is int partition ? (uint)partition : item);
            }
        }

        private int _canceled;
        private int _commits;
        private int _counted;
        private int _handed;
        private int _holds;
        private int _shutdowns;
        private int _waiting;

        /// <summary>
        ///     Delays the cancel of a wait, as the linked token of a real reader does, whose callback runs after the
        ///     cancel returns.
        /// </summary>
        internal TimeSpan CancelLag { get; init; }

        internal int Canceled => Volatile.Read(ref _canceled);
        internal int Commits => Volatile.Read(ref _commits);
        internal int Counted => Volatile.Read(ref _counted);
        internal int Handed => Volatile.Read(ref _handed);
        internal int Holds => Volatile.Read(ref _holds);
        internal int Shutdowns => Volatile.Read(ref _shutdowns);
        internal int Waiting => Volatile.Read(ref _waiting);
        internal Exception? ShutdownError { get; init; }
        internal TaskCompletionSource? ShutdownRelease { get; init; }

        public async Task<bool> HoldAsync(CancellationToken token)
        {
            while (true)
            {
                lock (_gate)
                {
                    if (_items.TryPeek(out var item))
                    {
                        if (item is Exception error)
                        {
                            _items.Dequeue();
                            throw error;
                        }

                        Interlocked.Increment(ref _holds);
                        _held = true;
                        return true;
                    }
                }

                try
                {
                    using var lagged = CancellationTokenSource.CreateLinkedTokenSource(CancellationToken.None);
                    await using var registration = token.Register(() =>
                    {
                        Thread.Sleep(CancelLag);
                        lagged.Cancel();
                    });
                    Interlocked.Increment(ref _waiting);
                    try
                    {
                        await _arrived.WaitAsync(lagged.Token);
                        // SemaphoreSlim removes a canceled waiter only in a continuation, so a push after the cancel
                        // can still end the wait. Such a wait ends canceled, and the message stays for the next hold.
                        lagged.Token.ThrowIfCancellationRequested();
                    }
                    finally
                    {
                        Interlocked.Decrement(ref _waiting);
                    }
                }
                catch (OperationCanceledException)
                {
                    Interlocked.Increment(ref _canceled);
                    return false;
                }
            }
        }

        public bool TryTakeHeld(GeoOrigin origin, object log, [NotNullWhen(true)] out GeoReceivedMessage? message)
        {
            message = null;
            lock (_gate)
            {
                if (!_held || !_items.TryPeek(out var item) || item is not uint partition)
                {
                    _held = false;
                    return false;
                }

                _items.Dequeue();
                Interlocked.Increment(ref _handed);
                message = new GeoReceivedMessage
                {
                    Origin = origin,
                    Message = null!,
                    CurrentOffset = 0,
                    PartitionId = partition,
                    Checkpoint = new GeoCheckpoint(origin, log, new Checkpoint(partition, 0, default))
                };
                return true;
            }
        }

        public void CountProcessed()
        {
            Volatile.Write(ref _counted, Handed);
        }

        public Task CommitAsync(Checkpoint checkpoint, CancellationToken token)
        {
            Interlocked.Increment(ref _commits);
            return Task.CompletedTask;
        }

        public void Mark(Checkpoint checkpoint)
        {
            Interlocked.Increment(ref _commits);
        }

        /// <summary>Drops the messages, as a seek of the only partition of a topic does.</summary>
        public Task SeekAsync(uint partitionId, PollingStrategy start, CancellationToken token)
        {
            lock (_gate)
            {
                _items.Clear();
            }

            return Task.CompletedTask;
        }

        public async Task ShutdownAsync(CancellationToken token)
        {
            if (ShutdownRelease is not null)
            {
                await ShutdownRelease.Task.WaitAsync(token);
            }

            Interlocked.Increment(ref _shutdowns);
            if (ShutdownError is not null)
            {
                throw ShutdownError;
            }
        }

        internal void Push(object item)
        {
            lock (_gate)
            {
                _items.Enqueue(item);
            }

            _arrived.Release();
        }
    }

    /// <summary>Serves the topic payments of the stream orders, and its shadows by the name of their origin.</summary>
    private sealed class FakeCatalog : IGeoCatalog
    {
        /// <summary>The id of the stream of the one shadow that a test has.</summary>
        private const uint SHADOW_ID = 7;

        private int _listings;
        private int _opened;

        internal bool Closed { get; private set; }

        /// <summary>Held while a test changes the shadows, so that no listing sees half of the change.</summary>
        internal object ListGate { get; } = new();
        internal DateTimeOffset CreatedAt { get; set; } = DateTimeOffset.UnixEpoch.AddDays(1);
        internal bool IsGeo { get; init; } = true;
        internal Exception? ListError { get; set; }
        internal FakeLog Local { get; init; } = new();
        internal int Opened => Volatile.Read(ref _opened);

        /// <summary>Runs once, when the next shadow opens.</summary>
        internal Action? OnOpen { get; set; }

        internal Exception? OpenError { get; set; }

        /// <summary>Holds each shadow that opens until it ends.</summary>
        internal Task OpenRelease { get; init; } = Task.CompletedTask;

        internal int Listings => Volatile.Read(ref _listings);
        internal string? ShadowOrigin { get; init; }
        internal ConcurrentDictionary<string, FakeLog> Shadows { get; } = new();
        internal string Stream { get; set; } = "orders";
        internal string Topic { get; set; } = "payments";
        internal bool TopicGone { get; set; }

        private GeoTopicNames Names => new(Stream, Topic);

        public Task ConnectAsync(CancellationToken token)
        {
            return Task.CompletedTask;
        }

        public Task<LocalGeoTopic> FindLocalAsync(CancellationToken token)
        {
            return Task.FromResult(new LocalGeoTopic(Names, ShadowOrigin, IsGeo));
        }

        public Task<IGeoLogConsumer> OpenLocalAsync(CancellationToken token)
        {
            return Task.FromResult<IGeoLogConsumer>(Local);
        }

        public Task<GeoTopicNames> FindNamesAsync(CancellationToken token)
        {
            return Task.FromResult(Names);
        }

        public Task<IReadOnlyList<ShadowStream>> ListShadowStreamsAsync(CancellationToken token)
        {
            Interlocked.Increment(ref _listings);
            if (ListError is { } error)
            {
                return Task.FromException<IReadOnlyList<ShadowStream>>(error);
            }

            lock (ListGate)
            {
                return Task.FromResult<IReadOnlyList<ShadowStream>>(
                [
                    new ShadowStream(99, "__shadow_dc-z_invoices", "dc-z"),
                    .. Shadows.Keys.Select(origin => new ShadowStream(SHADOW_ID, $"__shadow_{origin}_{Stream}", origin))
                ]);
            }
        }

        public Task<ShadowTopic?> FindTopicAsync(ShadowStream shadow, string topic, CancellationToken token)
        {
            return Task.FromResult<ShadowTopic?>(TopicGone || !Shadows.ContainsKey(shadow.Origin) ? null : new ShadowTopic(0, CreatedAt));
        }

        public async Task<IGeoLogConsumer> OpenShadowAsync(ShadowStream shadow, string topic, ShadowTopic found)
        {
            var error = OpenError;
            var log = Shadows.Single().Value;
            Interlocked.Increment(ref _opened);
            await OpenRelease;
            if (error is not null)
            {
                throw error;
            }

            OnOpen?.Invoke();
            OnOpen = null;
            return log;
        }

        public Task CloseAsync()
        {
            Closed = true;
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task given_a_leaving_shadow_when_shutdown_called_with_cancelled_token_should_cancel_shadow_shutdown_promptly()
    {
        var shadow = new FakeLog { ShutdownRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) };
        var catalog = new FakeCatalog();
        catalog.Shadows["dc-b"] = shadow;
        var consumer = new IggyGeoConsumer("readers", GeoSources.Both, TimeSpan.FromMilliseconds(20), catalog, false,
            NullLoggerFactory.Instance);
        await consumer.InitAsync(Token);
        await UntilAsync(() => consumer.Origins.Any(origin => origin.IsShadow));

        // Remove the shadow so Retire() starts ShutDownAsync(log) BEFORE ShutdownAsync() is called.
        lock (catalog.ListGate)
        {
            catalog.Shadows.Clear();
        }

        await UntilAsync(() => !consumer.Origins.Any(origin => origin.IsShadow));

        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        await Assert.ThrowsAsync<GeoReadException>(() =>
            consumer.ShutdownAsync(cancelled.Token).WaitAsync(TimeSpan.FromSeconds(2), Token));
        Assert.True(catalog.Closed);
    }

    [Fact]
    public async Task given_a_shadow_join_during_shutdown_when_the_logger_throws_should_close_the_new_reader()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var shadow = new FakeLog(1);
        var catalog = new FakeCatalog { Shadows = { ["dc-b"] = shadow }, OpenRelease = release.Task };
        var loggerError = new InvalidOperationException("The logger is closed.");
        using var factory = new ThrowingLoggerFactory(loggerError, LogLevel.Information);
        var consumer = new IggyGeoConsumer("billing", GeoSources.Both, Discovery, catalog, false, factory);
        await consumer.InitAsync(Token);
        await UntilAsync(() => catalog.Opened == 1);
        var shutdown = consumer.ShutdownAsync(Token);
        release.SetResult();

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            shutdown.WaitAsync(TimeSpan.FromSeconds(5), Token));
        Assert.Same(loggerError, error);
        Assert.Equal(1, shadow.Shutdowns);
        Assert.True(catalog.Closed);
    }

    [Fact]
    public async Task given_a_throwing_logger_when_geo_consumer_shuts_down_should_still_close_catalog_and_complete_shutdown()
    {
        var catalog = new FakeCatalog
        {
            Local = new FakeLog { ShutdownError = new IOException("local close failed") }
        };
        var loggerError = new InvalidOperationException("logger exploded");
        var throwingLoggerFactory = new ThrowingLoggerFactory(loggerError);
        var consumer = new IggyGeoConsumer("readers", GeoSources.LocalOnly, TimeSpan.FromSeconds(10), catalog, false,
            throwingLoggerFactory);
        await consumer.InitAsync(Token);

        var error = await Assert.ThrowsAsync<GeoReadException>(() =>
            consumer.ShutdownAsync(Token).WaitAsync(TimeSpan.FromSeconds(2), Token));
        Assert.Same(catalog.Local.ShutdownError, error.InnerException);
        Assert.True(catalog.Closed);
    }

    private sealed class ThrowingLoggerFactory(Exception error, LogLevel threshold = LogLevel.Warning) : ILoggerFactory
    {
        public void AddProvider(ILoggerProvider provider) { }
        public ILogger CreateLogger(string categoryName) => new ThrowingLogger(error, threshold);
        public void Dispose() { }

        private sealed class ThrowingLogger(Exception error, LogLevel threshold) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                if (logLevel >= threshold)
                {
                    throw error;
                }
            }
        }
    }
}
