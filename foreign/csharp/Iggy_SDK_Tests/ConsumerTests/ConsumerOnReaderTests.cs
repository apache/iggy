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

using System.Text;
using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Kinds;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Apache.Iggy.Tests.ConsumerTests;

/// <summary>
///     The consumer hands over one message at a time on a partition reader, and counts each message for an
///     automatic commit policy where its <see cref="CommitAfter" /> says.
/// </summary>
public sealed class ConsumerOnReaderTests
{
    private static readonly Identifier Stream = Identifier.Numeric(1);
    private static readonly Identifier Topic = Identifier.Numeric(2);
    private static readonly TimeSpan PromptLimit = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan RetryInterval = TimeSpan.FromMilliseconds(20);

    /// <summary>A lost reply drops the connection, so what follows it waits for the client to connect again.</summary>
    private static readonly TimeSpan LostReplyLimit = TimeSpan.FromSeconds(30);

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(CommitMode.Manual, false)]
    [InlineData(CommitMode.Auto, false)]
    [InlineData(CommitMode.OnRead, false)]
    [InlineData(CommitMode.Manual, true)]
    [InlineData(CommitMode.Auto, true)]
    [InlineData(CommitMode.OnRead, true)]
    public async Task given_a_retained_batch_when_its_partition_is_revoked_should_follow_the_commit_policy(
        CommitMode mode, bool restart)
    {
        using var cluster = new ReaderCluster(1) { Limit = 6, Assignment = [1] };
        using var client = await cluster.ConnectAsync();
        var commit = mode switch
        {
            CommitMode.OnRead => CommitPolicy.OnRead,
            CommitMode.Auto => CommitPolicy.Auto(new AutoCommit
            { Interval = TimeSpan.FromHours(1), After = CommitAfter.Delivery }),
            _ => CommitPolicy.Manual
        };
        await using var consumer = new IggyConsumer(client, new IggyConsumerConfig
        {
            StreamId = Stream,
            TopicId = Topic,
            Consumer = Consumer.Group("readers"),
            PollOptions = new PollOptions { MaxWait = TimeSpan.FromMilliseconds(100), Commit = commit },
            RetryInterval = RetryInterval
        }, NullLoggerFactory.Instance);
        await consumer.InitAsync(Token);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        await using var active = consumer.ReceiveAsync(timeout.Token).GetAsyncEnumerator(timeout.Token);
        Assert.True(await active.MoveNextAsync());
        Assert.Equal(0ul, active.Current.CurrentOffset);
        if (restart)
        {
            await active.DisposeAsync();
        }

        cluster.Assignment = [2];
        await UntilAsync(() => consumer.Partitions.SequenceEqual([2u]));
        ReceivedMessage next;
        if (restart)
        {
            next = (await ReceiveAsync(consumer, 1))[0];
        }
        else
        {
            Assert.True(await active.MoveNextAsync());
            next = active.Current;
        }
        Assert.Equal(mode == CommitMode.OnRead ? (1u, 1ul) : (2u, 0ul),
            (next.PartitionId, next.CurrentOffset));
    }

    [Fact]
    public async Task given_a_batch_taken_during_a_seek_when_the_seek_finishes_should_drop_the_old_remainder()
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.OnRead, 1);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        cluster.HoldFetches = true;
        cluster.HoldStores = true;
        await using var active = consumer.ReceiveAsync(timeout.Token).GetAsyncEnumerator(timeout.Token);
        var first = active.MoveNextAsync().AsTask();
        await UntilAsync(() => cluster.HeldFetches == 1);
        var seek = consumer.SeekAsync(1, PollingStrategy.Offset(4), timeout.Token);
        try
        {
            cluster.HoldFetches = false;
            await cluster.ReleaseHeldAsync();
            await UntilAsync(() => cluster.HeldStores == 1);
            Assert.True(await first);
            Assert.Equal(0ul, active.Current.CurrentOffset);
        }
        finally
        {
            cluster.HoldStores = false;
            await cluster.ReleaseHeldStoresAsync();
            await seek.WaitAsync(PromptLimit, Token);
        }

        Assert.True(await active.MoveNextAsync());
        Assert.Equal(4ul, active.Current.CurrentOffset);
    }

    [Fact]
    public async Task given_a_retained_batch_when_seeking_another_partition_should_keep_its_unread_messages()
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1, 2);
        var first = (await ReceiveAsync(consumer, 1))[0];
        var sought = first.PartitionId == 1 ? 2u : 1u;
        await consumer.SeekAsync(sought, PollingStrategy.Offset(4), Token);

        var next = (await ReceiveAsync(consumer, 1))[0];
        Assert.Equal((first.PartitionId, 1ul), (next.PartitionId, next.CurrentOffset));
    }

    [Theory]
    [InlineData("receive")]
    [InlineData("rented")]
    [InlineData("handler")]
    public async Task given_an_active_receive_loop_when_starting_another_loop_should_refuse_it(string loop)
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client,
            CommitPolicy.Auto(new AutoCommit { Every = CommitEvery.Message, After = CommitAfter.Processing }), 1);
        await using var active = consumer.ReceiveAsync(Token).GetAsyncEnumerator(Token);
        Assert.True(await active.MoveNextAsync());

        switch (loop)
        {
            case "receive":
                await using (var rejected = consumer.ReceiveAsync(Token).GetAsyncEnumerator(Token))
                {
                    await Assert.ThrowsAsync<InvalidOperationException>(async () => await rejected.MoveNextAsync());
                }
                break;
            case "rented":
                await using (var rejected = consumer.ReceiveRentedAsync(Token).GetAsyncEnumerator(Token))
                {
                    await Assert.ThrowsAsync<InvalidOperationException>(async () => await rejected.MoveNextAsync());
                }
                break;
            default:
                await Assert.ThrowsAsync<InvalidOperationException>(() => consumer.ConsumeAsync(
                    (_, _) => throw new ApplicationException("An overlapping handler must not run."), Token));
                break;
        }

        Assert.False(cluster.Stored.ContainsKey(1));
        await active.DisposeAsync();
        Assert.Equal(1ul, (await ReceiveAsync(consumer, 1))[0].CurrentOffset);
    }

    [Fact]
    public async Task given_an_active_handler_when_starting_a_receive_loop_should_refuse_it()
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failure = new ApplicationException("Handler failed.");
        var consuming = consumer.ConsumeAsync(async (_, _) =>
        {
            entered.SetResult();
            await release.Task.WaitAsync(PromptLimit, Token);
            throw failure;
        }, Token);
        await entered.Task.WaitAsync(PromptLimit, Token);
        try
        {
            await using var rejected = consumer.ReceiveAsync(Token).GetAsyncEnumerator(Token);
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await rejected.MoveNextAsync());
        }
        finally
        {
            release.SetResult();
            Assert.Same(failure, await Assert.ThrowsAsync<ApplicationException>(() => consuming));
        }

        Assert.Equal(0ul, (await ReceiveAsync(consumer, 1))[0].CurrentOffset);
    }

    [Fact]
    public async Task given_a_resumed_rented_iteration_should_keep_the_previous_message_readable()
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        ReceivedRentedMessage first;
        await using (var initial = consumer.ReceiveRentedAsync(timeout.Token).GetAsyncEnumerator(timeout.Token))
        {
            Assert.True(await initial.MoveNextAsync());
            first = initial.Current;
        }

        using (first)
        {
            await using var resumed = consumer.ReceiveRentedAsync(timeout.Token).GetAsyncEnumerator(timeout.Token);
            Assert.True(await resumed.MoveNextAsync());
            using var second = resumed.Current;
            Assert.Equal(0ul, first.CurrentOffset);
            Assert.Equal(1ul, second.CurrentOffset);
            Assert.Equal("first-payload", Encoding.UTF8.GetString(first.Message.Payload.Span));
            Assert.Equal("second-payload", Encoding.UTF8.GetString(second.Message.Payload.Span));
        }
    }

    [Theory]
    [InlineData(CommitMode.Manual, false, 1)]
    [InlineData(CommitMode.OnRead, false, 1)]
    [InlineData(CommitMode.Auto, false, 1)]
    [InlineData(CommitMode.Manual, true, 1)]
    [InlineData(CommitMode.OnRead, true, 1)]
    [InlineData(CommitMode.Auto, true, 1)]
    [InlineData(CommitMode.Manual, false, 2)]
    [InlineData(CommitMode.Manual, true, 2)]
    public async Task given_partial_iterations_when_receiving_again_should_resume_unread_messages(
        CommitMode mode, bool rented, int take)
    {
        using var cluster = new ReaderCluster(1) { Limit = 8 };
        using var client = await cluster.ConnectAsync();
        var commit = mode switch
        {
            CommitMode.OnRead => CommitPolicy.OnRead,
            CommitMode.Auto => CommitPolicy.Auto(new AutoCommit
            { Interval = TimeSpan.FromHours(1), After = CommitAfter.Processing }),
            _ => CommitPolicy.Manual
        };
        await using var consumer = await StartAsync(client, commit, 1);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        List<ulong> offsets = [];
        for (var iteration = 0; iteration < 3; iteration++)
        {
            var taken = 0;
            if (rented)
            {
                await foreach (var message in consumer.ReceiveRentedAsync(timeout.Token))
                {
                    using (message)
                    {
                        offsets.Add(message.CurrentOffset);
                    }
                    if (++taken == take) break;
                }
            }
            else
            {
                offsets.AddRange((await ReceiveAsync(consumer, take)).Select(message => message.CurrentOffset));
            }
        }

        Assert.Equal(Enumerable.Range(0, 3 * take).Select(offset => (ulong)offset), offsets);
        await consumer.ShutdownAsync(Token);
        if (mode == CommitMode.Manual)
        {
            Assert.False(cluster.Stored.ContainsKey(1));
        }
        else
        {
            Assert.Equal((ulong)(3 * take - 1), cluster.Stored[1]);
        }
        await using var restarted = await StartAsync(client, CommitPolicy.Manual, 1);
        var resumed = await ReceiveAsync(restarted, 1);
        Assert.Equal(mode == CommitMode.Manual ? 0ul : (ulong)(3 * take), resumed[0].CurrentOffset);
    }

    [Fact]
    public async Task given_a_new_iteration_when_processing_should_count_the_previous_message()
    {
        using var cluster = new ReaderCluster(1) { Limit = 4 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client,
            CommitPolicy.Auto(new AutoCommit { Every = CommitEvery.Message, After = CommitAfter.Processing }), 1);
        Assert.Equal(0ul, (await ReceiveAsync(consumer, 1))[0].CurrentOffset);
        Assert.False(cluster.Stored.ContainsKey(1));
        Assert.Equal(1ul, (await ReceiveAsync(consumer, 1))[0].CurrentOffset);
        await UntilAsync(() => cluster.Stored.TryGetValue(1, out var offset) && offset == 0);
        await consumer.ShutdownAsync(Token);
        Assert.Equal(1ul, cluster.Stored[1]);
    }

    [Fact]
    public async Task given_a_partial_iteration_when_seeking_should_discard_the_unread_remainder()
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);
        Assert.Equal(0ul, (await ReceiveAsync(consumer, 1))[0].CurrentOffset);
        await consumer.SeekAsync(1, PollingStrategy.Offset(4), Token);
        Assert.Equal(4ul, (await ReceiveAsync(consumer, 1))[0].CurrentOffset);
    }

    [Fact]
    public async Task given_a_partial_iteration_when_switching_handlers_should_keep_unread_messages()
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);
        Assert.Equal(0ul, (await ReceiveAsync(consumer, 1))[0].CurrentOffset);
        var failure = new InvalidOperationException("Handler failed.");
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => consumer.ConsumeAsync((message, _) =>
        {
            Assert.Equal(1ul, message.CurrentOffset);
            return Task.FromException(failure);
        }, Token));
        Assert.Same(failure, error);
        Assert.Equal(1ul, (await ReceiveAsync(consumer, 1))[0].CurrentOffset);
    }

    [Fact]
    public async Task given_a_typed_partial_iteration_when_receiving_again_should_resume_unread_messages()
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = new IggyConsumer<string>(client, new IggyConsumerConfig<string>
        {
            StreamId = Stream,
            TopicId = Topic,
            Consumer = Consumer.New(4),
            Partitions = [1],
            PollOptions = new PollOptions { MaxWait = TimeSpan.FromMilliseconds(100), Commit = CommitPolicy.Manual },
            Deserializer = new Utf8Deserializer()
        }, NullLoggerFactory.Instance);
        await consumer.InitAsync(Token);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        List<ulong> offsets = [];
        for (var iteration = 0; iteration < 3; iteration++)
        {
            await foreach (var message in consumer.ReceiveDeserializedAsync(timeout.Token))
            {
                offsets.Add(message.CurrentOffset);
                break;
            }
        }
        Assert.Equal([0ul, 1ul, 2ul], offsets);
    }

    [Fact]
    public async Task given_a_standalone_consumer_of_two_partitions_when_receiving_should_hand_over_every_message()
    {
        using var cluster = new ReaderCluster(2);
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1, 2);

        var received = await ReceiveAsync(consumer, 4);

        Assert.Equal([(1u, 0ul), (1u, 1ul), (2u, 0ul), (2u, 1ul)],
            received.Select(message => (message.PartitionId, message.CurrentOffset)).Order());
        Assert.All(received, message => Assert.Equal(message.CurrentOffset, message.Checkpoint!.Offset));
    }

    [Fact]
    public async Task given_manual_commits_when_committing_a_received_message_should_store_its_offset()
    {
        using var cluster = new ReaderCluster(1);
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);
        var received = await ReceiveAsync(consumer, 1);

        await consumer.CommitAsync(received[0].Checkpoint!, Token);

        Assert.Equal(0ul, cluster.Stored[1]);
    }

    /// <summary>A message counts once the application reads the stream again, and the last one on shutdown.</summary>
    [Fact]
    public async Task given_auto_commit_after_processing_when_reading_the_stream_again_should_count_the_previous_message()
    {
        using var cluster = new ReaderCluster(1);
        using var client = await cluster.ConnectAsync();
        var consumer = await StartAsync(client,
            CommitPolicy.Auto(new AutoCommit { Every = CommitEvery.Message, After = CommitAfter.Processing }), 1);
        await using var messages = consumer.ReceiveAsync(Token).GetAsyncEnumerator(Token);

        Assert.True(await messages.MoveNextAsync());
        await Task.Delay(TimeSpan.FromMilliseconds(200), Token);
        Assert.False(cluster.Stored.ContainsKey(1));
        Assert.True(await messages.MoveNextAsync());
        await UntilAsync(() => cluster.Stored.TryGetValue(1, out var stored) && stored == 0);
        await consumer.ShutdownAsync(Token);

        Assert.Equal(1ul, cluster.Stored[1]);
    }

    [Fact]
    public async Task given_auto_commit_after_delivery_when_a_message_is_handed_over_should_count_it_at_once()
    {
        using var cluster = new ReaderCluster(1);
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client,
            CommitPolicy.Auto(new AutoCommit { Every = CommitEvery.Message, After = CommitAfter.Delivery }), 1);
        await using var messages = consumer.ReceiveAsync(Token).GetAsyncEnumerator(Token);

        Assert.True(await messages.MoveNextAsync());

        await UntilAsync(() => cluster.Stored.TryGetValue(1, out var stored) && stored == 0);
    }

    /// <summary>A handler that fails ends the loop with its error, and its message never counts.</summary>
    [Fact]
    public async Task given_auto_commit_after_processing_when_a_handler_fails_should_end_the_loop_without_counting_it()
    {
        using var cluster = new ReaderCluster(1);
        using var client = await cluster.ConnectAsync();
        var consumer = await StartAsync(client,
            CommitPolicy.Auto(new AutoCommit { Interval = TimeSpan.FromHours(1), After = CommitAfter.Processing }), 1);
        var failure = new InvalidOperationException("The handler failed.");

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => consumer.ConsumeAsync(
            (message, _) => message.CurrentOffset == 1 ? Task.FromException(failure) : Task.CompletedTask, Token));
        await consumer.ShutdownAsync(Token);

        Assert.Same(failure, error);
        Assert.Equal(0ul, cluster.Stored[1]);
    }

    /// <summary>
    ///     A shutdown that starts while a handler runs waits for it, because the message counts only once its handler
    ///     returns with success. This handler fails, so only the message before it is stored.
    /// </summary>
    [Fact]
    public async Task given_auto_commit_after_processing_when_shutting_down_during_a_handler_should_not_count_its_message()
    {
        using var cluster = new ReaderCluster(1);
        using var client = await cluster.ConnectAsync();
        var consumer = await StartAsync(client,
            CommitPolicy.Auto(new AutoCommit { Interval = TimeSpan.FromHours(1), After = CommitAfter.Processing }), 1);
        var failure = new InvalidOperationException("The handler failed.");
        var handling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consuming = consumer.ConsumeAsync(async (message, _) =>
        {
            if (message.CurrentOffset == 1)
            {
                handling.SetResult();
                await release.Task;
                throw failure;
            }
        }, Token);
        await handling.Task.WaitAsync(PromptLimit, Token);

        var shutdown = consumer.ShutdownAsync(Token);
        await Task.WhenAny(shutdown, Task.Delay(TimeSpan.FromMilliseconds(200), Token));
        var waited = !shutdown.IsCompleted;
        release.SetResult();
        await shutdown;

        Assert.Same(failure, await Assert.ThrowsAsync<InvalidOperationException>(() => consuming));
        Assert.True(waited);
        Assert.Equal(0ul, cluster.Stored[1]);
    }

    /// <summary>
    ///     The first shutdown waits for the handler that runs. A second shutdown waits for the first instead of
    ///     returning while it still runs.
    /// </summary>
    [Fact]
    public async Task given_a_shutdown_in_progress_when_shutting_down_again_should_wait_for_the_first()
    {
        using var cluster = new ReaderCluster(1);
        using var client = await cluster.ConnectAsync();
        var consumer = await StartAsync(client,
            CommitPolicy.Auto(new AutoCommit { Interval = TimeSpan.FromHours(1), After = CommitAfter.Processing }), 1);
        var handling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consuming = consumer.ConsumeAsync(async (message, _) =>
        {
            if (message.CurrentOffset == 1)
            {
                handling.SetResult();
                await release.Task;
            }
        }, Token);
        await handling.Task.WaitAsync(PromptLimit, Token);
        var first = consumer.ShutdownAsync(Token);

        var second = consumer.ShutdownAsync(Token);
        await Task.WhenAny(second, Task.Delay(TimeSpan.FromMilliseconds(200), Token));
        var waited = !second.IsCompleted;
        release.SetResult();
        await first.WaitAsync(PromptLimit, Token);
        await second.WaitAsync(PromptLimit, Token);
        await consuming.WaitAsync(PromptLimit, Token);

        Assert.True(waited);
        Assert.Equal(1ul, cluster.Stored[1]);
    }

    /// <summary>
    ///     With on read commits the server stored both messages of the read, but the application took only the
    ///     first, so shutdown moves the offset back to it.
    /// </summary>
    [Fact]
    public async Task given_on_read_when_shutting_down_after_part_of_a_batch_should_move_the_offset_back_to_the_last_message_taken()
    {
        using var cluster = new ReaderCluster(1);
        using var client = await cluster.ConnectAsync();
        var consumer = await StartAsync(client, CommitPolicy.OnRead, 1);
        await using var messages = consumer.ReceiveAsync(Token).GetAsyncEnumerator(Token);
        Assert.True(await messages.MoveNextAsync());
        Assert.Equal(1ul, cluster.Stored[1]);

        await consumer.ShutdownAsync(Token);

        Assert.Equal(0ul, cluster.Stored[1]);
    }

    /// <summary>
    ///     The server refuses the store of the shutdown as not owned, and then every read for the owner for its poll
    ///     quota. A cancel of the token of the shutdown ends those reads, and the shutdown fails with the refusal of
    ///     the store, which leaves the offset where the server stored it.
    /// </summary>
    [Fact]
    public async Task given_on_read_when_every_read_for_the_owner_of_a_refused_shutdown_store_hits_the_poll_quota_should_end_the_shutdown_at_a_cancel()
    {
        using var cluster = new ReaderCluster(1);
        using var client = await cluster.ConnectAsync();
        var consumer = await StartAsync(client, CommitPolicy.OnRead, 1);
        await using var messages = consumer.ReceiveAsync(Token).GetAsyncEnumerator(Token);
        Assert.True(await messages.MoveNextAsync());
        cluster.NextStoreNotOwned = true;
        cluster.ProbeRefusal = VsrError.DEFERRED_POLL_CAPACITY_EXCEEDED;
        var probes = cluster.Probes;
        using var canceling = CancellationTokenSource.CreateLinkedTokenSource(Token);

        var shutdown = consumer.ShutdownAsync(canceling.Token);
        await UntilAsync(() => cluster.Probes > probes);
        await canceling.CancelAsync();

        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
            shutdown.WaitAsync(PromptLimit, Token));
        Assert.Equal(VsrError.CONSUMER_GROUP_PARTITION_NOT_OWNED, error.StatusCode);
        Assert.Equal(1ul, cluster.Stored[1]);
    }

    [Fact]
    public async Task given_a_message_that_does_not_decode_when_receiving_should_end_the_stream_with_its_skip()
    {
        using var cluster = new ReaderCluster(1) { Limit = 5 };
        cluster.Undecodable.Add(2);
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        List<ulong> offsets = [];

        var error = await Assert.ThrowsAsync<ReadException>(async () =>
        {
            await foreach (var message in consumer.ReceiveAsync(timeout.Token))
            {
                offsets.Add(message.CurrentOffset);
            }
        });

        Assert.Equal([0ul, 1ul], offsets);
        Assert.Equal((MessagePolling.Offset, 3ul), (error.Skip!.Value.Kind, error.Skip.Value.Value));
    }

    /// <summary>
    ///     Six refusals in a row stop the partition in the reader, and the stream ends with that error, as the Rust
    ///     consumer does. A seek to Next reads the partition again after its stored offset once the refusal clears.
    /// </summary>
    [Fact]
    public async Task given_lasting_refusals_that_stop_a_partition_when_receiving_should_end_with_the_stop_until_a_seek()
    {
        using var cluster = new ReaderCluster(1);
        cluster.Unauthorized.Add(1);
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);

        var error = await Assert.ThrowsAsync<ReadException>(() => ReceiveAsync(consumer, 1));
        cluster.Unauthorized.Clear();
        await consumer.SeekAsync(1, PollingStrategy.Next(), Token);
        var received = await ReceiveAsync(consumer, 2);

        Assert.Equal((1u, VsrError.UNAUTHORIZED, true, true), (error.PartitionId,
            Assert.IsType<IggyInvalidStatusCodeException>(error.InnerException).StatusCode, error.StopsPartition,
            error.IsResumable));
        Assert.Equal([0ul, 1ul], received.Select(message => message.CurrentOffset));
    }

    /// <summary>
    ///     The history of the position is gone, so the reader stops the partition and the stream ends with that
    ///     error. A seek to Next reads on after the last committed message.
    /// </summary>
    [Fact]
    public async Task given_a_lost_history_that_stops_a_partition_when_receiving_should_end_with_the_stop_until_a_seek()
    {
        using var cluster = new ReaderCluster(1) { Limit = 4 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);

        var error = await Assert.ThrowsAsync<ReadException>(() => ReceiveUntilLostHistoryAsync(consumer, cluster));
        cluster.HistoryRefused.Clear();
        await consumer.SeekAsync(1, PollingStrategy.Next(), Token);
        var resumed = await ReceiveAsync(consumer, 1);

        Assert.Equal((1u, VsrError.HISTORY_UNAVAILABLE, true, true), (error.PartitionId,
            Assert.IsType<IggyInvalidStatusCodeException>(error.InnerException).StatusCode, error.StopsPartition,
            error.IsResumable));
        Assert.Equal([1ul], resumed.Select(message => message.CurrentOffset));
    }

    /// <summary>
    ///     A committing read that lost its reply stays pending until the next read shows what it stored. A stop before
    ///     that read reports the lost read instead of its own error, since a seek to Next would skip what it stored.
    /// </summary>
    [Fact]
    public async Task given_a_pending_lost_read_when_a_lost_history_stops_the_partition_should_report_the_lost_read()
    {
        using var cluster = new ReaderCluster(1) { Limit = 4 };
        cluster.OnLostCommittingRead = () => cluster.HistoryRefused.Add(1);
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.OnRead, 1);
        var first = await ReceiveAsync(consumer, 2);
        cluster.LoseNextCommittingRead = true;

        var error = await Assert.ThrowsAsync<ReadException>(() => ReceiveAsync(consumer, 1, LostReplyLimit));

        Assert.Equal([0ul, 1ul], first.Select(message => message.CurrentOffset));
        Assert.Equal((1u, VsrError.FETCH_PROGRESS_UNCERTAIN, true, true), (error.PartitionId,
            Assert.IsType<IggyInvalidStatusCodeException>(error.InnerException).StatusCode, error.StopsPartition,
            error.IsResumable));
    }

    /// <summary>
    ///     A lost read stored offsets 4 and 5, and retention deleted them before the reader read them again. The
    ///     reader reports that range once and stops no partition. The stream ends with that error, as the Rust
    ///     consumer does, because nothing else tells the application of the loss. The next stream reads on after
    ///     the range.
    /// </summary>
    [Fact]
    public async Task given_on_read_with_a_lost_range_when_receiving_should_end_the_stream_with_the_range()
    {
        var log = new PartitionReaderTests.ScriptedLog { End = 4, RecoveryRetainsFrom = 14 };
        await using var consumer = new IggyConsumer(log.Client(), new IggyConsumerConfig
        {
            StreamId = Stream,
            TopicId = Topic,
            Consumer = Consumer.New(4),
            Partitions = [1],
            PollOptions = new PollOptions
            {
                Count = 4,
                MaxWait = TimeSpan.FromMilliseconds(100),
                Commit = CommitPolicy.OnRead
            },
            RetryInterval = RetryInterval
        }, NullLoggerFactory.Instance);
        await consumer.InitAsync(Token);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        List<ulong> offsets = [];

        var error = await Assert.ThrowsAsync<ReadException>(async () =>
        {
            await foreach (var message in consumer.ReceiveAsync(timeout.Token))
            {
                offsets.Add(message.CurrentOffset);
                if (message.CurrentOffset == 0)
                {
                    // The loss is armed first, so no read takes the new messages before it.
                    log.LoseNextCommittingRead = true;
                    log.End = 6;
                }
            }
        });
        var resumed = await ReceiveAsync(consumer, 1);

        Assert.Equal([0ul, 1ul, 2ul, 3ul], offsets);
        Assert.Equal((new OffsetRange(4, 5), false), (error.Lost, error.StopsPartition));
        Assert.Equal([6ul], resumed.Select(message => message.CurrentOffset));
    }

    /// <summary>
    ///     The create of a missing group lands, but its reply is lost. The init fails with the unknown outcome and
    ///     releases the create in the client, so the later metadata writes of the client go out.
    /// </summary>
    [Fact]
    public async Task given_a_missing_group_when_its_create_has_an_unknown_outcome_should_release_it()
    {
        const ulong operation = 7;
        var client = new Mock<IIggyClient>();
        client.Setup(mock => mock.CreateConsumerGroupAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<string>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new VsrRequestOutcomeUnknownException(new IOException("The reply was lost."), operation));
        await using var consumer = new IggyConsumer(client.Object, new IggyConsumerConfig
        {
            StreamId = Stream,
            TopicId = Topic,
            Consumer = Consumer.Group("readers"),
            CreateConsumerGroupIfNotExists = true
        }, NullLoggerFactory.Instance);

        await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => consumer.InitAsync(Token));

        client.Verify(mock => mock.AbandonOperationAsync(operation), Times.Once());
    }

    /// <summary>
    ///     A missing group that the consumer must not create fails the init with the Iggy code of a missing group, the
    ///     code that the consumers of the other SDKs report.
    /// </summary>
    [Fact]
    public async Task given_a_missing_group_when_auto_create_is_off_should_fail_with_its_iggy_code()
    {
        var client = new Mock<IIggyClient>();
        await using var consumer = new IggyConsumer(client.Object, new IggyConsumerConfig
        {
            StreamId = Stream,
            TopicId = Topic,
            Consumer = Consumer.Group("readers"),
            CreateConsumerGroupIfNotExists = false
        }, NullLoggerFactory.Instance);

        var error = await Assert.ThrowsAsync<ConsumerGroupNotFoundException>(() => consumer.InitAsync(Token));

        Assert.Equal(5003, error.StatusCode);
        client.Verify(mock => mock.CreateConsumerGroupAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
            It.IsAny<string>(), It.IsAny<CancellationToken>()), Times.Never());
    }

    /// <summary>
    ///     The first message of a last start is above the byte limit of a read, so the reader stops the partition
    ///     until a seek that only the application can choose. The stream ends with the error, as it does for a message
    ///     that does not decode, instead of waiting on a partition that never reads again.
    /// </summary>
    [Fact]
    public async Task given_a_last_start_with_an_oversized_first_message_when_receiving_should_end_the_stream_with_its_stop()
    {
        using var cluster = new ReaderCluster(1) { Limit = 4, OversizedLast = true };
        using var client = await cluster.ConnectAsync();
        await using var consumer = new IggyConsumer(client, new IggyConsumerConfig
        {
            StreamId = Stream,
            TopicId = Topic,
            Consumer = Consumer.New(4),
            Partitions = [1],
            PollingStrategy = PollingStrategy.Last(),
            PollOptions = new PollOptions { MaxWait = TimeSpan.FromMilliseconds(100) },
            RetryInterval = RetryInterval
        }, NullLoggerFactory.Instance);
        await consumer.InitAsync(Token);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);

        var error = await Assert.ThrowsAsync<ReadException>(async () =>
        {
            await foreach (var _ in consumer.ReceiveAsync(timeout.Token))
            {
            }
        });

        Assert.Equal((1u, VsrError.INVALID_SIZE_BYTES, true, false), (error.PartitionId,
            Assert.IsType<IggyInvalidStatusCodeException>(error.InnerException).StatusCode, error.StopsPartition,
            error.IsResumable));
    }

    [Fact]
    public async Task given_a_cancel_after_a_message_when_receiving_should_stop_without_an_error()
    {
        using var cluster = new ReaderCluster(1) { Limit = 4 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(Token);
        var received = 0;

        await foreach (var _ in consumer.ReceiveAsync(cancellation.Token))
        {
            received++;
            await cancellation.CancelAsync();
        }

        Assert.Equal(1, received);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task given_a_handler_that_stops_consuming_when_it_returns_should_not_receive_another_message(bool shutdown)
    {
        using var cluster = new ReaderCluster(1) { Limit = 4 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.OnRead, 1);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(Token);
        List<ulong> received = [];

        await consumer.ConsumeAsync(async (message, _) =>
        {
            received.Add(message.CurrentOffset);
            if (shutdown)
            {
                await consumer.ShutdownAsync(Token);
            }
            else
            {
                await cancellation.CancelAsync();
            }
        }, cancellation.Token);
        await consumer.ShutdownAsync(Token);

        Assert.Equal([0ul], received);
        Assert.Equal(0ul, cluster.Stored[1]);
    }

    [Fact]
    public async Task given_a_typed_consumer_when_receiving_should_deserialize_each_payload()
    {
        using var cluster = new ReaderCluster(1);
        using var client = await cluster.ConnectAsync();
        await using var consumer = new IggyConsumer<string>(client, new IggyConsumerConfig<string>
        {
            StreamId = Stream,
            TopicId = Topic,
            Consumer = Consumer.New(4),
            Partitions = [1],
            PollOptions = new PollOptions { MaxWait = TimeSpan.FromMilliseconds(100) },
            Deserializer = new Utf8Deserializer()
        }, NullLoggerFactory.Instance);
        await consumer.InitAsync(Token);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);

        List<string?> payloads = [];
        await foreach (var message in consumer.ReceiveDeserializedAsync(timeout.Token))
        {
            payloads.Add(message.Data);
            if (payloads.Count == 2)
            {
                break;
            }
        }

        Assert.Equal(["first-payload", "second-payload"], payloads);
    }

    [Fact]
    public async Task given_rented_messages_when_receiving_should_keep_the_batch_until_each_message_is_disposed()
    {
        using var cluster = new ReaderCluster(1);
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        List<ReceivedRentedMessage> received = [];

        await foreach (var message in consumer.ReceiveRentedAsync(timeout.Token))
        {
            received.Add(message);
            if (received.Count == 2)
            {
                break;
            }
        }

        Assert.Equal("second-payload", Encoding.UTF8.GetString(received[1].Message.Payload.Span));
        Assert.Equal([0ul, 1ul], received.Select(message => message.Checkpoint!.Offset));
        foreach (var message in received)
        {
            message.Dispose();
        }
    }

    [Theory]
    [InlineData(CommitMode.Auto, CommitAfter.Processing)]
    [InlineData(CommitMode.Auto, CommitAfter.Marked)]
    [InlineData(CommitMode.Manual, CommitAfter.Processing)]
    public async Task given_a_failing_handler_when_consuming_again_should_redeliver_the_failed_message(
        CommitMode mode, CommitAfter after)
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        var commit = mode == CommitMode.Manual
            ? CommitPolicy.Manual
            : CommitPolicy.Auto(new AutoCommit { Interval = TimeSpan.FromHours(1), After = after });
        await using var consumer = await StartAsync(client, commit, 1);

        var failedOnce = false;
        var seen = new List<ulong>();
        await Assert.ThrowsAsync<InvalidOperationException>(() => consumer.ConsumeAsync((message, _) =>
        {
            seen.Add(message.CurrentOffset);
            if (message.CurrentOffset == 1 && !failedOnce)
            {
                failedOnce = true;
                return Task.FromException(new InvalidOperationException("transient handler error"));
            }

            return Task.CompletedTask;
        }, Token));

        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Token);
        await consumer.ConsumeAsync((message, _) =>
        {
            seen.Add(message.CurrentOffset);
            if (message.CurrentOffset >= 2)
            {
                stop.Cancel();
            }

            return Task.CompletedTask;
        }, stop.Token);

        Assert.Equal([0ul, 1ul, 1ul, 2ul], seen);
    }

    [Fact]
    public async Task given_shutdown_during_init_join_when_join_finishes_should_leave_group_and_throw_disposed()
    {
        using var cluster = new ReaderCluster(1) { Limit = 4, Assignment = [1], HoldJoins = true };
        using var client = await cluster.ConnectAsync();

        var consumer = new IggyConsumer(client, new IggyConsumerConfig
        {
            StreamId = Stream,
            TopicId = Topic,
            Consumer = Consumer.Group("readers"),
            PollOptions = new PollOptions { MaxWait = TimeSpan.FromMilliseconds(50), Commit = CommitPolicy.Manual },
            RetryInterval = RetryInterval
        }, NullLoggerFactory.Instance);

        var init = consumer.InitAsync(Token);
        await UntilAsync(() => cluster.HeldJoins == 1);

        var shutdown = consumer.ShutdownAsync(Token);
        Assert.False(shutdown.IsCompleted);
        cluster.HoldJoins = false;
        await cluster.ReleaseHeldJoinsAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(() => init.WaitAsync(PromptLimit, Token));
        await shutdown.WaitAsync(PromptLimit, Token);
        Assert.Equal(1, cluster.Leaves);
    }

    [Fact]
    public async Task given_a_consume_handler_when_calling_shutdown_under_auto_processing_should_store_handled_message_offset()
    {
        using var cluster = new ReaderCluster(1) { Limit = 4 };
        using var client = await cluster.ConnectAsync();
        var commit = CommitPolicy.Auto(new AutoCommit
        {
            Interval = TimeSpan.FromHours(1),
            After = CommitAfter.Processing
        });
        await using var consumer = await StartAsync(client, commit, 1);

        await consumer.ConsumeAsync(async (message, _) =>
        {
            if (message.CurrentOffset == 0)
            {
                await consumer.ShutdownAsync(Token);
            }
        }, Token);

        Assert.True(cluster.Stored.TryGetValue(1, out var stored));
        Assert.Equal(0ul, stored);
    }

    [Fact]
    public async Task given_background_task_spawned_by_handler_when_it_calls_shutdown_later_should_wait_for_active_handler()
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        await using var consumer = await StartAsync(client, CommitPolicy.Manual, 1);

        var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseSecond = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondFinished = 0;
        var startedShutdown = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? spawnedShutdown = null;

        var consume = consumer.ConsumeAsync(async (message, _) =>
        {
            if (message.CurrentOffset == 0)
            {
                spawnedShutdown = Task.Run(async () =>
                {
                    await secondStarted.Task.WaitAsync(PromptLimit, Token);
                    var shutdown = consumer.ShutdownAsync(Token);
                    startedShutdown.SetResult();
                    await shutdown;
                    Assert.Equal(1, Volatile.Read(ref secondFinished));
                }, Token);
                return;
            }

            if (message.CurrentOffset == 1)
            {
                secondStarted.TrySetResult();
                await releaseSecond.Task.WaitAsync(PromptLimit, Token);
                Volatile.Write(ref secondFinished, 1);
            }
        }, Token);

        await secondStarted.Task.WaitAsync(PromptLimit, Token);
        await startedShutdown.Task.WaitAsync(PromptLimit, Token);
        Assert.NotNull(spawnedShutdown);
        Assert.False(spawnedShutdown.IsCompleted);

        releaseSecond.SetResult();
        await Task.WhenAll(consume, spawnedShutdown).WaitAsync(PromptLimit, Token);
    }

    [Fact]
    public async Task given_receive_under_auto_processing_when_shutdown_runs_concurrently_should_never_throw_null_reference()
    {
        using var cluster = new ReaderCluster(1) { Limit = 200 };
        using var client = await cluster.ConnectAsync();
        var commit = CommitPolicy.Auto(new AutoCommit
        {
            Interval = TimeSpan.FromHours(1),
            After = CommitAfter.Processing
        });

        for (var iteration = 0; iteration < 30; iteration++)
        {
            await using var consumer = await StartAsync(client, commit, 1);
            await using var messages = consumer.ReceiveAsync(Token).GetAsyncEnumerator(Token);
            Assert.True(await messages.MoveNextAsync().AsTask().WaitAsync(PromptLimit, Token));
            var handed = messages.Current.CurrentOffset;
            var move = Task.Run(async () => await messages.MoveNextAsync(), Token);
            var shutdown = consumer.ShutdownAsync(Token);
            await Task.WhenAll(move, shutdown).WaitAsync(PromptLimit, Token);
            Assert.Equal(await move ? messages.Current.CurrentOffset : handed, cluster.Stored[1]);
        }
    }

    [Fact]
    public async Task given_consume_when_shutdown_runs_concurrently_should_never_run_handler_after_shutdown_returns()
    {
        using var cluster = new ReaderCluster(1) { Limit = 200 };
        using var client = await cluster.ConnectAsync();

        for (var iteration = 0; iteration < 30; iteration++)
        {
            var consumer = await StartAsync(client, CommitPolicy.Manual, 1);
            var shutdownReturned = 0;
            var startedAfterShutdown = 0;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var consumeTask = consumer.ConsumeAsync(async (_, _) =>
            {
                if (Volatile.Read(ref shutdownReturned) != 0)
                {
                    Volatile.Write(ref startedAfterShutdown, 1);
                }

                entered.TrySetResult();
                await Task.Yield();
            }, Token);

            await entered.Task.WaitAsync(PromptLimit, Token);
            await consumer.ShutdownAsync(Token);
            Volatile.Write(ref shutdownReturned, 1);
            await consumeTask.WaitAsync(PromptLimit, Token);

            Assert.Equal(0, Volatile.Read(ref startedAfterShutdown));
        }
    }

    private static async Task<IggyConsumer> StartAsync(TcpMessageStream client, CommitPolicy commit,
        params uint[] partitions)
    {
        var consumer = new IggyConsumer(client, new IggyConsumerConfig
        {
            StreamId = Stream,
            TopicId = Topic,
            Consumer = Consumer.New(4),
            Partitions = partitions,
            PollOptions = new PollOptions { MaxWait = TimeSpan.FromMilliseconds(100), Commit = commit },
            RetryInterval = RetryInterval
        }, NullLoggerFactory.Instance);
        await consumer.InitAsync(Token);
        return consumer;
    }

    private static async Task<List<ReceivedMessage>> ReceiveAsync(IggyConsumer consumer, int count,
        TimeSpan? limit = null)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(limit ?? PromptLimit);
        List<ReceivedMessage> received = [];
        await foreach (var message in consumer.ReceiveAsync(timeout.Token))
        {
            received.Add(message);
            if (received.Count == count)
            {
                break;
            }
        }

        return received;
    }

    /// <summary>
    ///     Commits offset 0 of partition 1, then loses the history of its position and reads on until the stop ends
    ///     the stream.
    /// </summary>
    private static async Task ReceiveUntilLostHistoryAsync(IggyConsumer consumer, ReaderCluster cluster)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        await foreach (var message in consumer.ReceiveAsync(timeout.Token))
        {
            if (message.CurrentOffset == 0)
            {
                await consumer.CommitAsync(message.Checkpoint!, Token);
                cluster.HistoryRefused.Add(1);
            }
        }
    }

    private static async Task UntilAsync(Func<bool> predicate)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Token);
        timeout.CancelAfter(PromptLimit);
        while (!predicate())
        {
            await Task.Delay(5, timeout.Token);
        }
    }

    private sealed class Utf8Deserializer : IDeserializer<string>
    {
        public string Deserialize(ReadOnlyMemory<byte> data)
        {
            return Encoding.UTF8.GetString(data.Span);
        }
    }
}
