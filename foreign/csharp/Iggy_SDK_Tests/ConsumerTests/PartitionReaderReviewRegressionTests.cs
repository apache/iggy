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

using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Extensions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.Kinds;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Apache.Iggy.Tests.ConsumerTests;

public sealed class PartitionReaderReviewRegressionTests
{
    private static readonly Identifier Stream = Identifier.Numeric(1);
    private static readonly Identifier Topic = Identifier.Numeric(2);
    private static readonly TimeSpan PromptLimit = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan RetryInterval = TimeSpan.FromMilliseconds(20);

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task given_a_departed_partition_when_committing_after_leave_should_send_store_to_server_instead_of_silently_succeeding()
    {
        using var cluster = new ReaderCluster(1) { Limit = 4, Assignment = [1] };
        using var client = await cluster.ConnectAsync();
        await using var reader = await client.Reader(Stream, Topic, Consumer.Group("readers"))
            .WithOptions(new PollOptions { MaxWait = TimeSpan.FromMilliseconds(100), Commit = CommitPolicy.Manual })
            .WithRetryInterval(RetryInterval)
            .BuildAsync(Token);

        var batch = await reader.NextAsync(Token);
        var checkpoint = batch.Checkpoint!;

        cluster.Assignment = [2];
        await UntilAsync(() => reader.Partitions.SequenceEqual([2u]));

        cluster.StoresNotOwned = true;
        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
            reader.CommitAsync(checkpoint, Token).WaitAsync(PromptLimit, Token));
        Assert.Equal(VsrError.CONSUMER_GROUP_PARTITION_NOT_OWNED, error.StatusCode);
    }

    [Fact]
    public async Task given_a_manual_commit_with_unknown_outcome_when_close_flushes_lower_auto_offset_should_not_regress_stored_offset()
    {
        using var cluster = new ReaderCluster(1) { Limit = 6 };
        using var client = await cluster.ConnectAsync();
        var reader = await client.Reader(Stream, Topic, Consumer.New(1))
            .WithPartitions(1)
            .WithOptions(new PollOptions
            {
                Count = 2,
                MaxWait = TimeSpan.FromMilliseconds(100),
                Commit = CommitPolicy.Auto(new AutoCommit
                {
                    Interval = TimeSpan.FromHours(1),
                    After = CommitAfter.Marked
                })
            })
            .WithRetryInterval(RetryInterval)
            .BuildAsync(Token);

        try
        {
            var first = await reader.NextAsync(Token); // offsets 0..1
            var second = await reader.NextAsync(Token); // offsets 2..3

            // Mark lower offset 1 for auto-commit, then manually commit higher offset 3 with an unknown outcome.
            reader.Mark(first.Checkpoint!);
            cluster.LoseNextStoreReply = true;
            await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() =>
                reader.CommitAsync(second.Checkpoint!, Token).WaitAsync(TimeSpan.FromSeconds(15), Token));
            Assert.Equal(3ul, cluster.Stored[1]);
        }
        finally
        {
            await reader.CloseAsync(Token);
        }

        // Close must not overwrite the uncertain higher offset 3 with the lower auto-counted offset 1.
        Assert.Equal(3ul, cluster.Stored[1]);
    }

    [Fact]
    public async Task given_a_leaving_partition_store_held_when_close_cancels_leave_loop_should_still_flush_counted_offset()
    {
        using var cluster = new ReaderCluster(1) { Limit = 4, Assignment = [1] };
        using var client = await cluster.ConnectAsync();
        var reader = await client.Reader(Stream, Topic, Consumer.Group("readers"))
            .WithOptions(new PollOptions
            {
                MaxWait = TimeSpan.FromMilliseconds(100),
                Commit = CommitPolicy.Auto(new AutoCommit
                {
                    Interval = TimeSpan.FromHours(1),
                    After = CommitAfter.Delivery
                })
            })
            .WithRetryInterval(RetryInterval)
            .BuildAsync(Token);

        var batch = await reader.NextAsync(Token);
        Assert.Equal(1ul, batch.Checkpoint!.Offset);

        // Hold the leaving store triggered by rebalance, then close the reader before releasing the store.
        cluster.HoldStores = true;
        cluster.Assignment = [2];
        await UntilAsync(() => cluster.HeldStores == 1);

        var closing = reader.CloseAsync(Token).AsTask();
        cluster.HoldStores = false;
        await cluster.ReleaseHeldStoresAsync();
        await closing.WaitAsync(PromptLimit, Token);

        Assert.Equal(1ul, cluster.Stored[1]);
    }

    [Fact]
    public async Task given_a_contended_manual_commit_when_auto_commit_loop_runs_should_flush_uncontended_partition_and_resignal_after_release()
    {
        using var cluster = new ReaderCluster(1) { Limit = 4 };
        using var client = await cluster.ConnectAsync();
        await using var reader = await client.Reader(Stream, Topic, Consumer.New(1))
            .WithPartitions(1, 2)
            .WithOptions(new PollOptions
            {
                Count = 2,
                MaxWait = TimeSpan.FromMilliseconds(100),
                Commit = CommitPolicy.Auto(new AutoCommit
                {
                    Interval = TimeSpan.FromMilliseconds(50),
                    After = CommitAfter.Marked
                })
            })
            .WithRetryInterval(RetryInterval)
            .BuildAsync(Token);

        PolledMessages? p1 = null;
        PolledMessages? p2 = null;
        while (p1 is null || p2 is null)
        {
            var batch = await reader.NextAsync(Token);
            if (batch.PartitionId == 1)
            {
                p1 = batch;
            }
            else if (batch.PartitionId == 2)
            {
                p2 = batch;
            }
        }

        // Hold a manual commit on partition 1 at offset 0 while marking higher offsets on both partition 1 and 2.
        cluster.HoldStores = true;
        var manual = reader.CommitAsync(p1.CheckpointAt(0)!, Token);
        await UntilAsync(() => cluster.HeldStores == 1);

        reader.Mark(p1.CheckpointAt(1)!);
        reader.Mark(p2.CheckpointAt(1)!);

        // Uncontended partition 2 must enter store even while partition 1's StoreLock is held by manual commit.
        await UntilAsync(() => cluster.HeldStores == 2);
        cluster.HoldStores = false;
        await cluster.ReleaseHeldStoresAsync();
        await manual.WaitAsync(PromptLimit, Token);

        // After manual commit releases StoreLock, CommitAsync must re-signal auto-commit for partition 1 offset 1.
        await UntilAsync(() => cluster.Stored.TryGetValue(1, out var s1) && s1 == 1ul
            && cluster.Stored.TryGetValue(2, out var s2) && s2 == 1ul);
    }

    [Fact]
    public async Task given_a_pre_send_not_connected_failure_on_committing_read_when_partition_leaves_should_not_emit_false_14010()
    {
        var mock = new Mock<IIggyClient>();
        var p1Reads = 0;
        var readFailed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        uint[] assigned = [1];

        mock.Setup(c => c.JoinConsumerGroupAsync(
                It.IsAny<Identifier>(), It.IsAny<Identifier>(), It.IsAny<Identifier>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        mock.Setup(c => c.LeaveConsumerGroupAsync(
                It.IsAny<Identifier>(), It.IsAny<Identifier>(), It.IsAny<Identifier>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        mock.Setup(c => c.PollMessagesAsync(
                It.IsAny<Identifier>(), It.IsAny<Identifier>(), It.IsAny<uint>(), It.IsAny<Consumer>(),
                It.IsAny<PollingStrategy>(), It.IsAny<PollOptions>(), It.IsAny<CancellationToken>()))
            .Returns<Identifier, Identifier, uint, Consumer, PollingStrategy, PollOptions, CancellationToken>(
                (_, _, pid, _, _, _, _) =>
                {
                    if (pid == 1)
                    {
                        var call = Interlocked.Increment(ref p1Reads);
                        // Call 1 is the OnRead start check poll; call 2 delivers offset 0; call 3+ fails pre-send.
                        if (call <= 2)
                        {
                            return Task.FromResult(new PolledMessages
                            {
                                PartitionId = 1,
                                CurrentOffset = 0,
                                Context = new PartitionContext(10, 1, 1),
                                Messages =
                                [
                                    new MessageResponse
                                    {
                                        Header = new Messages.MessageHeader { Offset = 0, Id = 1, PayloadLength = 1 },
                                        Payload = [1]
                                    }
                                ]
                            });
                        }

                        readFailed.TrySetResult();
                        return Task.FromException<PolledMessages>(new NotConnectedException());
                    }

                    return Task.FromResult(new PolledMessages
                    {
                        PartitionId = pid,
                        CurrentOffset = 0,
                        Context = new PartitionContext(20, 1, 2),
                        Messages =
                        [
                            new MessageResponse
                            {
                                Header = new Messages.MessageHeader { Offset = 0, Id = 2, PayloadLength = 1 },
                                Payload = [2]
                            }
                        ]
                    });
                });

        var settings = new ReaderSettings(Stream, Topic, Consumer.Group("readers"), [], PollingStrategy.Next(),
            new PollOptions { MaxWait = TimeSpan.FromMilliseconds(100), Commit = CommitPolicy.OnRead },
            0, 0, RetryInterval);
        await using var reader = new PartitionReader(mock.Object,
            new SimpleAssignmentProvider(() => Volatile.Read(ref assigned)), settings, NullLogger.Instance);

        // First committing read succeeds and delivers offset 0 on partition 1.
        var first = await reader.NextAsync(Token);
        Assert.Equal(1u, first.PartitionId);

        // Next committing read fails pre-send with NotConnectedException (must NOT set state.Lost).
        var secondTask = reader.NextAsync(Token).AsTask();
        await readFailed.Task.WaitAsync(PromptLimit, Token);
        var readEx = await Assert.ThrowsAsync<ReadException>(() => secondTask.WaitAsync(PromptLimit, Token));
        Assert.IsType<NotConnectedException>(readEx.InnerException);

        // Partition 1 leaves and partition 2 is assigned; reader must deliver partition 2 without a false 14010.
        Volatile.Write(ref assigned, [2u]);
        PolledMessages? delivered = null;
        while (delivered is null)
        {
            try
            {
                delivered = await reader.NextAsync(Token).AsTask().WaitAsync(PromptLimit, Token);
            }
            catch (ReadException error)
            {
                Assert.Null(error.Lost);
                Assert.IsType<NotConnectedException>(error.InnerException);
            }
        }
        Assert.Equal(2u, delivered.PartitionId);
    }

    private sealed class SimpleAssignmentProvider(Func<IReadOnlyList<uint>> get) : IConsumerGroupAssignmentProvider
    {
        public ulong MetadataWatermark => 0;

        public Task<IReadOnlyList<uint>> GetAssignedPartitionsAsync(Identifier streamId, Identifier topicId,
            Identifier groupId, bool resync, CancellationToken token = default) => Task.FromResult(get());
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        var deadline = Environment.TickCount64 + (long)PromptLimit.TotalMilliseconds;
        while (!condition())
        {
            if (Environment.TickCount64 >= deadline)
            {
                throw new TimeoutException("Condition was not met within the timeout.");
            }
            await Task.Delay(10, Token);
        }
    }
}
