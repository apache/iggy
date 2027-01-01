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

using System.Buffers.Binary;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Kinds;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging.Abstractions;
using static Apache.Iggy.Tests.VsrTests.MockFrames;

namespace Apache.Iggy.Tests.VsrTests;

/// <summary>
///     Group polls resolve the partition client-side from the coordinator's assignment. Mirrors
///     <c>foreign/go/client/tcp/tcp_group_polling_test.go</c>.
/// </summary>
public sealed class GroupPollingTests
{
    private const int SyncGroupCode = CommandCodes.SYNC_CONSUMER_GROUP_CODE;
    private const int PollMessagesCode = CommandCodes.POLL_MESSAGES_CODE;

    [Fact]
    public async Task given_member_holding_no_partitions_when_polled_twice_should_report_no_assignment_and_sync_twice()
    {
        using var node = new MockNode();
        node.Serve(request => request.Code == SyncGroupCode
            ? Reply(OPERATION_NON_REPLICATED, AssignmentBody(9, []))
            : Answer(request));
        using var client = await ConnectAsync(node);

        var first = await PollOnceAsync(client);
        var second = await PollOnceAsync(client);

        Assert.Equal(PolledMessages.NoAssignedPartition, first.PartitionId);
        Assert.Empty(first.Messages);
        Assert.Equal(PolledMessages.NoAssignedPartition, second.PartitionId);
        Assert.Empty(second.Messages);
        Assert.Equal(2, node.Requests(SyncGroupCode));
        Assert.Equal(0, node.Requests(PollMessagesCode));
    }

    [Fact]
    public async Task given_empty_assignment_when_polled_again_should_resync_and_poll_the_assigned_partition()
    {
        using var node = new MockNode();
        var syncs = 0;
        node.Serve(request => request.Code switch
        {
            // A join returns before any partition installs the new member as its owner.
            SyncGroupCode => Reply(OPERATION_NON_REPLICATED,
                ++syncs == 1 ? AssignmentBody(1, []) : AssignmentBody(2, [7])),
            PollMessagesCode => Reply(request.Operation, EmptyBatchBody(7)),
            GET_CLUSTER_METADATA_CODE => StandaloneRoster(node.Port),
            _ => Answer(request)
        });
        using var client = await ConnectAsync(node);

        var first = await PollOnceAsync(client);
        var second = await PollOnceAsync(client);

        Assert.Equal(PolledMessages.NoAssignedPartition, first.PartitionId);
        Assert.Equal(7u, second.PartitionId);
        Assert.Equal(2, node.Requests(SyncGroupCode));
        Assert.Equal(1, node.Requests(PollMessagesCode));
    }

    [Fact]
    public async Task given_rebalance_outlasting_the_attempts_when_polled_should_report_no_assignment()
    {
        using var node = new MockNode();
        node.Serve(request => request.Code switch
        {
            SyncGroupCode => Reply(OPERATION_NON_REPLICATED, AssignmentBody(9, [0])),
            // The server marks a stale assignment with the resync sentinel.
            PollMessagesCode => Reply(request.Operation, EmptyBatchBody(uint.MaxValue)),
            GET_CLUSTER_METADATA_CODE => StandaloneRoster(node.Port),
            _ => Answer(request)
        });
        using var client = await ConnectAsync(node);

        var polled = await PollOnceAsync(client);

        Assert.Equal(PolledMessages.NoAssignedPartition, polled.PartitionId);
        Assert.Empty(polled.Messages);
        Assert.Equal(2, node.Requests(PollMessagesCode));
        Assert.Equal(3, node.Requests(SyncGroupCode));
    }

    [Fact]
    public async Task given_fenced_poll_when_resynced_should_poll_the_new_assignment()
    {
        using var node = new MockNode();
        var generation = 1ul;
        node.Serve(request =>
        {
            switch (request.Code)
            {
                case SyncGroupCode:
                    return Reply(OPERATION_NON_REPLICATED, AssignmentBody(generation, [(uint)generation]));
                case PollMessagesCode when generation == 1:
                    // The member no longer owns the partition at this generation.
                    generation = 2;
                    return Reply(request.Operation, EmptyBatchBody(uint.MaxValue));
                case PollMessagesCode:
                    return Reply(request.Operation, EmptyBatchBody(2));
                case GET_CLUSTER_METADATA_CODE:
                    return StandaloneRoster(node.Port);
                default:
                    return Answer(request);
            }
        });
        using var client = await ConnectAsync(node);

        var polled = await PollOnceAsync(client);

        Assert.Equal(2u, polled.PartitionId);
        Assert.Equal(2, node.Requests(SyncGroupCode));
        Assert.Equal(2, node.Requests(PollMessagesCode));
    }

    [Fact]
    public async Task given_a_caller_context_when_a_group_poll_is_fenced_should_resync_and_report_the_fence()
    {
        using var node = new MockNode();
        node.Serve(request => request.Code switch
        {
            SyncGroupCode => Reply(OPERATION_NON_REPLICATED, AssignmentBody(9, [0])),
            PollMessagesCode => Reply(request.Operation, [], VsrError.CONSUMER_GROUP_PARTITION_NOT_OWNED),
            GET_CLUSTER_METADATA_CODE => StandaloneRoster(node.Port),
            _ => Answer(request)
        });
        using var client = await ConnectAsync(node);

        var fence = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => client.PollMessagesAsync(
            Identifier.Numeric(1), Identifier.Numeric(2), null, Consumer.Group(3),
            PollingStrategy.Next().WithContext(new PartitionContext(17, 9, 52)), 10, false,
            TestContext.Current.CancellationToken));

        Assert.Equal(VsrError.CONSUMER_GROUP_PARTITION_NOT_OWNED, fence.StatusCode);
        Assert.Equal(1, node.Requests(PollMessagesCode));
        Assert.Equal(2, node.Requests(SyncGroupCode));
    }

    /// <summary>A fully zero context names no owner, so a fence re-syncs and polls the new assignment.</summary>
    [Fact]
    public async Task given_a_fully_zero_caller_context_when_a_group_poll_is_fenced_should_resync_and_poll_the_new_assignment()
    {
        using var node = new MockNode();
        var generation = 1ul;
        node.Serve(request =>
        {
            switch (request.Code)
            {
                case SyncGroupCode:
                    return Reply(OPERATION_NON_REPLICATED, AssignmentBody(generation, [(uint)generation]));
                case PollMessagesCode when generation == 1:
                    generation = 2;
                    return Reply(request.Operation, [], VsrError.CONSUMER_GROUP_PARTITION_NOT_OWNED);
                case PollMessagesCode:
                    return Reply(request.Operation, EmptyBatchBody(2));
                case GET_CLUSTER_METADATA_CODE:
                    return StandaloneRoster(node.Port);
                default:
                    return Answer(request);
            }
        });
        using var client = await ConnectAsync(node);

        var polled = await client.PollMessagesAsync(Identifier.Numeric(1), Identifier.Numeric(2), null,
            Consumer.Group(3), PollingStrategy.Next().WithContext(default), 10, false,
            TestContext.Current.CancellationToken);

        Assert.Equal(2u, polled.PartitionId);
        Assert.Equal(2, node.Requests(SyncGroupCode));
        Assert.Equal(2, node.Requests(PollMessagesCode));
    }

    [Fact]
    public async Task given_a_pending_first_sync_when_an_unrelated_topic_is_deleted_should_keep_the_assignment()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        var parked = new TaskCompletionSource<MockRequest>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Serve(request =>
        {
            if (request.Code == SyncGroupCode && parked.TrySetResult(request))
            {
                return null;
            }

            return request.Code switch
            {
                SyncGroupCode => Reply(OPERATION_NON_REPLICATED, AssignmentBody(1, [7])),
                PollMessagesCode => Reply(request.Operation, EmptyBatchBody(7)),
                GET_CLUSTER_METADATA_CODE => StandaloneRoster(node.Port),
                _ => Answer(request)
            };
        });

        using var client = await ConnectAsync(node);
        var pending = PollOnceAsync(client);
        var sync = await parked.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        await client.DeleteTopicAsync(Identifier.Numeric(1), Identifier.Numeric(99), token);
        await node.AnswerParkedAsync(sync, Reply(OPERATION_NON_REPLICATED, AssignmentBody(1, [7])));
        Assert.Equal(7u, (await pending).PartitionId);
        Assert.Equal(1, node.Requests(SyncGroupCode));
    }

    [Fact]
    public async Task given_a_held_older_group_sync_when_newer_assignment_arrives_should_not_replace_newer_partitions()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        var syncCount = 0;
        var parkedOldSync = new TaskCompletionSource<MockRequest>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Serve(request =>
        {
            if (request.Code == SyncGroupCode)
            {
                var n = Interlocked.Increment(ref syncCount);
                if (n == 1)
                {
                    parkedOldSync.TrySetResult(request);
                    return null;
                }
                var newer = Reply(OPERATION_NON_REPLICATED, AssignmentBody(2, [0, 1]));
                BinaryPrimitives.WriteUInt64LittleEndian(newer.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET), 20);
                return newer;
            }
            if (request.Code == PollMessagesCode)
            {
                var pid = BinaryPrimitives.ReadUInt32LittleEndian(request.Body.AsSpan(request.Body.Length - 18, 4));
                return Reply(request.Operation, EmptyBatchBody(pid));
            }
            return request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request);
        });

        using var client = await ConnectAsync(node);
        var slowPoll = PollOnceAsync(client);
        var oldSyncReq = await parkedOldSync.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        var fastPoll = await PollOnceAsync(client);
        Assert.Equal(0u, fastPoll.PartitionId);

        var older = Reply(OPERATION_NON_REPLICATED, AssignmentBody(1, [0]));
        BinaryPrimitives.WriteUInt64LittleEndian(older.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET), 10);
        await node.AnswerParkedAsync(oldSyncReq, older);
        await slowPoll;

        var polled = new[] { (await PollOnceAsync(client)).PartitionId, (await PollOnceAsync(client)).PartitionId };
        Assert.Contains(0u, polled);
        Assert.Contains(1u, polled);
    }

    [Fact]
    public async Task given_a_held_group_sync_when_leaving_and_rejoining_should_ignore_old_sync_reply()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        var syncCount = 0;
        var parkedOldSync = new TaskCompletionSource<MockRequest>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Serve(request =>
        {
            if (request.Code == SyncGroupCode)
            {
                var n = Interlocked.Increment(ref syncCount);
                if (n == 1)
                {
                    parkedOldSync.TrySetResult(request);
                    return null;
                }
                return Reply(OPERATION_NON_REPLICATED, AssignmentBody(1, [0, 1]));
            }
            if (request.Code == PollMessagesCode)
            {
                var pid = BinaryPrimitives.ReadUInt32LittleEndian(request.Body.AsSpan(request.Body.Length - 18, 4));
                return Reply(request.Operation, EmptyBatchBody(pid));
            }
            return request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request);
        });

        using var client = await ConnectAsync(node);
        var oldPoll = PollOnceAsync(client);
        var oldSyncReq = await parkedOldSync.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        await client.LeaveConsumerGroupAsync(Identifier.Numeric(1), Identifier.Numeric(2), Identifier.Numeric(3), token);
        await client.JoinConsumerGroupAsync(Identifier.Numeric(1), Identifier.Numeric(2), Identifier.Numeric(3), token);
        _ = await PollOnceAsync(client);

        await node.AnswerParkedAsync(oldSyncReq, Reply(OPERATION_NON_REPLICATED, AssignmentBody(1, [0])));
        await oldPoll;

        var polled = new[] { (await PollOnceAsync(client)).PartitionId, (await PollOnceAsync(client)).PartitionId };
        Assert.Contains(0u, polled);
        Assert.Contains(1u, polled);
    }

    [Fact]
    public async Task given_a_held_group_sync_when_deleting_and_recreating_group_should_ignore_old_sync_reply()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        var syncCount = 0;
        var parkedOldSync = new TaskCompletionSource<MockRequest>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Serve(request =>
        {
            if (request.Code == SyncGroupCode)
            {
                var n = Interlocked.Increment(ref syncCount);
                if (n == 1)
                {
                    parkedOldSync.TrySetResult(request);
                    return null;
                }
                return Reply(OPERATION_NON_REPLICATED, AssignmentBody(1, [0, 1]));
            }
            if (request.Code == PollMessagesCode)
            {
                var pid = BinaryPrimitives.ReadUInt32LittleEndian(request.Body.AsSpan(request.Body.Length - 18, 4));
                return Reply(request.Operation, EmptyBatchBody(pid));
            }
            return request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request);
        });

        using var client = await ConnectAsync(node);
        var oldPoll = PollOnceAsync(client);
        var oldSyncReq = await parkedOldSync.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        await client.DeleteConsumerGroupAsync(Identifier.Numeric(1), Identifier.Numeric(2), Identifier.Numeric(3), token);
        await client.JoinConsumerGroupAsync(Identifier.Numeric(1), Identifier.Numeric(2), Identifier.Numeric(3), token);
        _ = await PollOnceAsync(client);

        await node.AnswerParkedAsync(oldSyncReq, Reply(OPERATION_NON_REPLICATED, []));
        await oldPoll;

        var polled = new[] { (await PollOnceAsync(client)).PartitionId, (await PollOnceAsync(client)).PartitionId };
        Assert.Contains(0u, polled);
        Assert.Contains(1u, polled);
        Assert.Equal(2, node.Requests(SyncGroupCode));
    }

    private static async Task<TcpMessageStream> ConnectAsync(MockNode node)
    {
        var configuration = new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp
        };
        var client = new TcpMessageStream(configuration, NullLoggerFactory.Instance);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await client.LoginUserAsync("user", "secret", TestContext.Current.CancellationToken);

        return client;
    }

    private static Task<PolledMessages> PollOnceAsync(TcpMessageStream client)
    {
        return client.PollMessagesAsync(Identifier.Numeric(1), Identifier.Numeric(2), null, Consumer.Group(3),
            PollingStrategy.Next(), 10, false, TestContext.Current.CancellationToken);
    }

    private static byte[] EmptyBatchBody(uint partitionId)
    {
        var body = new byte[40];
        BinaryPrimitives.WriteUInt32LittleEndian(body.AsSpan(0, 4), partitionId);

        return body;
    }
}
