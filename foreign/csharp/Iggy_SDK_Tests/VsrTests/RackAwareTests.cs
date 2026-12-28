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
using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Text;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Extensions;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Kinds;
using Apache.Iggy.Tests.Utils;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using static Apache.Iggy.Tests.VsrTests.MockFrames;

namespace Apache.Iggy.Tests.VsrTests;

/// <summary>
///     A client with a rack reads from an in-sync replica in its rack and sends balanced messages to the primaries
///     in it. Mirrors <c>core/sdk/src/driver/racks.rs</c> and <c>core/sdk/src/driver/tests/racks.rs</c>.
/// </summary>
public sealed class RackAwareTests
{
    private const string Rack = "zone-a";
    private const byte Primary = 0;

    private static readonly Identifier Stream = Identifier.Numeric(1);
    private static readonly Identifier Topic = Identifier.Numeric(2);
    private static readonly TopicKey Key = new(Stream, Topic);
    private static readonly PartitionContext Route = new(17, 0, 1);

    /// <summary>How long a replica of a reader test holds an empty read before its reply.</summary>
    private static readonly TimeSpan EmptyReadPause = TimeSpan.FromMilliseconds(20);

    private static readonly DeferredPollOptions NoWait = new()
    {
        MaxWait = TimeSpan.Zero,
        RequestTimeout = TimeSpan.FromSeconds(5)
    };

    [Fact]
    public void given_in_sync_replicas_in_the_rack_when_choosing_should_spread_the_partitions_over_them()
    {
        var racks = Racks();

        Assert.Equal(new byte[] { 1, 2, 1, 2 }, ReadNodes(racks, Rack, [0, 1, 2, 3], Primary, 0));
    }

    [Fact]
    public void given_a_primary_in_the_rack_or_no_replica_there_when_choosing_should_read_from_the_primary()
    {
        var racks = Racks();

        Assert.Equal(new byte[] { 2 }, ReadNodes(racks, Rack, [1], 2, 0));
        Assert.Equal(new byte[] { 3 }, ReadNodes(racks, "zone-c", [1], Primary, 0));
        Assert.Equal(new[] { Primary }, ReadNodes(racks, "zone-d", [1], Primary, 0));
    }

    [Fact]
    public void given_a_replica_out_of_sync_when_choosing_should_skip_it()
    {
        var racks = Racks();
        racks.SetTopic(Key, new Dictionary<uint, IReadOnlyList<byte>> { [0] = [0, 2, 3] });

        Assert.Equal(new byte[] { 2, Primary }, ReadNodes(racks, Rack, [0, 1], Primary, 0));
    }

    [Fact]
    public void given_a_paused_node_or_partition_when_choosing_should_read_elsewhere_until_the_pause_ends()
    {
        var racks = Racks();
        const long now = 1_000;
        racks.PauseNode(1, now);
        racks.PausePartitions(Key, [1], now);

        Assert.Equal(new byte[] { 2, Primary }, ReadNodes(racks, Rack, [0, 1], Primary, now));
        Assert.Equal(new byte[] { 1, 2 }, ReadNodes(racks, Rack, [0, 1], Primary, now + RackCache.REPLICA_READ_PAUSE_MS));
    }

    [Fact]
    public void given_a_topic_without_in_sync_replicas_when_choosing_should_read_from_the_primary()
    {
        var nodes = new[] { Primary };

        Racks().ReadNodes(Rack, new TopicKey(Stream, Identifier.Numeric(9)), [0], nodes, 0);

        Assert.Equal(new[] { Primary }, nodes);
    }

    [Fact]
    public void given_due_lookups_when_claiming_should_hand_each_to_one_caller_per_ttl()
    {
        var racks = new RackCache();

        Assert.True(racks.ClaimNodes(0));
        Assert.False(racks.ClaimNodes(0));
        Assert.True(racks.ClaimNodes(RackCache.RACKS_TTL_MS));
        Assert.True(racks.ClaimTopic(Key, 0));
        Assert.False(racks.ClaimTopic(Key, 0));
    }

    [Fact]
    public void given_primaries_in_and_out_of_the_rack_when_balancing_should_prefer_local_and_unknown_ones()
    {
        var (mixed, mixedKnown) = RackCache.PreferredPartitions(5, partition => partition switch
        {
            0 or 3 => true,
            1 => false,
            _ => null
        });
        var (remote, remoteKnown) = RackCache.PreferredPartitions(3, partition => partition == 1 ? null : false);
        var (local, localKnown) = RackCache.PreferredPartitions(2, partition => partition == 1);

        Assert.Equal(new uint[] { 0, 2, 3, 4 }, mixed);
        Assert.False(mixedKnown);
        Assert.Empty(remote);
        Assert.False(remoteKnown);
        Assert.Equal(new uint[] { 1 }, local);
        Assert.True(localKnown);
    }

    [Fact]
    public void given_preferred_partitions_when_balancing_should_cycle_them_on_the_shared_cursor()
    {
        var state = new ConsumerGroupClientState();

        Assert.Equal(new uint[] { 1, 4, 1 }, Enumerable.Range(0, 3).Select(_ => state.NextBalancedPartition(Key, 6, [1, 4])));
        Assert.Equal(3u, state.NextBalancedPartition(Key, 6));
    }

    [Fact]
    public void given_a_failed_replica_read_when_judged_should_pause_the_replica_only_for_its_own_failure()
    {
        Exception[] ofTheSession =
        [
            VsrError.FromServer(VsrError.UNAUTHENTICATED, "unauthenticated"),
            VsrError.FromServer(VsrError.SESSION_MISMATCH, "mismatched session"),
            VsrError.FromServer(VsrError.STALE_CLIENT, "stale session"),
            new VsrSessionEvictedException(EvictionReason.NoSession,
                VsrError.FromServer(VsrError.UNAUTHENTICATED, "evicted")),
            new IggyInvalidStatusCodeException(VsrError.TRANSIENT_NOT_ACCEPTED, "detached link", true,
                VsrError.FromServer(VsrError.UNAUTHENTICATED, "no session on this link"))
        ];
        Exception[] ofTheReplica =
        [
            VsrError.FromServer(VsrError.INVALID_COMMAND, "unknown command"),
            VsrError.FromServer(VsrError.NOT_PRIMARY, "not primary"),
            VsrError.FromServer(VsrError.TRANSIENT_NOT_ACCEPTED, "busy"),
            new IOException("link lost"),
            new NotConnectedException()
        ];

        Assert.All(ofTheSession, failure => Assert.False(TcpMessageStream.PausesReplica(failure, false, false)));
        Assert.All(ofTheReplica, failure => Assert.True(TcpMessageStream.PausesReplica(failure, false, false)));
        Assert.All(ofTheReplica, failure => Assert.False(TcpMessageStream.PausesReplica(failure, true, false)));
        Assert.All(ofTheReplica, failure => Assert.False(TcpMessageStream.PausesReplica(failure, false, true)));
    }

    [Fact]
    public void given_a_node_racks_reply_when_mapped_should_read_ascending_nodes_and_refuse_a_malformed_one()
    {
        Assert.Equal(new Dictionary<byte, string> { [0] = "zone-b", [2] = Rack },
            Mappers.BinaryMapper.MapNodeRacks(NodeRacksBody((0, "zone-b"), (2, Rack))));
        Assert.Throws<MalformedResponseException>(() => Mappers.BinaryMapper.MapNodeRacks([2, 1, 0, 1, 0]));
        Assert.Throws<MalformedResponseException>(() => Mappers.BinaryMapper.MapNodeRacks([1, 1, 3, 97]));
        Assert.Throws<MalformedResponseException>(() => Mappers.BinaryMapper.MapNodeRacks([0, 9]));
    }

    /// <summary>
    ///     A fetch that stores no offset and reads no stored one goes to the replica in the rack of the client as a
    ///     FetchMessagesFromReplica with the body of the fetch, and nothing reaches the primary. Partition 3 has no
    ///     replica in the rack, so the readiness groups split it off.
    /// </summary>
    [Fact]
    public async Task given_a_replica_in_the_rack_when_fetched_should_send_the_fetch_to_it()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;

        var groups = await client.ReadinessGroupsAsync(Stream, Topic, [3, 0, 1, 2], token);
        using var reply = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);

        Assert.Equal<IReadOnlyList<uint>>([[0u, 1u, 2u], [3u]], groups);
        Assert.Equal([0u, 1u], reply.Sections.Select(section => section.PartitionId));
        Assert.Equal(1, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(0, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.Equal(1, cluster.Coordinator.Requests(CommandCodes.GET_NODE_RACKS_CODE));
        Assert.Equal(1, cluster.Coordinator.Requests(CommandCodes.GET_PARTITIONS_CODE));
    }

    /// <summary>
    ///     A fetch that commits or starts at Next needs the primary, and so does one whose targets read on
    ///     different nodes.
    /// </summary>
    [Fact]
    public async Task given_a_progress_or_mixed_fetch_when_fetched_should_send_it_to_the_primary()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 3], token);

        (await client.FetchMessagesAsync(Stream, Topic, Targets(0), Consumer.New(4), 10, true, NoWait, token))
            .Dispose();
        (await client.FetchMessagesAsync(Stream, Topic, [(0, PollingStrategy.Next().WithContext(Route))],
            Consumer.New(4), 10, false, NoWait, token)).Dispose();
        (await client.FetchMessagesAsync(Stream, Topic, Targets(0, 3), Consumer.New(4), 10, false, NoWait, token))
            .Dispose();

        Assert.Equal(3, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.Equal(0, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
    }

    /// <summary>
    ///     A replica that fails the whole read is asked once and paused, the same fetch goes to the primary, and the
    ///     next one reads from the primary too.
    /// </summary>
    [Fact]
    public async Task given_a_replica_that_fails_the_read_when_fetched_should_read_from_the_primary_and_pause_it()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, [], VsrError.INVALID_COMMAND));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);

        using var first = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);
        using var second = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);

        Assert.Equal(2, first.Sections.Count);
        Assert.Equal(1, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(2, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
    }

    /// <summary>
    ///     A replica that detaches its link from the session it still holds says nothing of the replica, so the
    ///     fetch reads from the primary and the replica serves the next one.
    /// </summary>
    [Theory]
    [InlineData(VsrError.UNAUTHENTICATED)]
    [InlineData(VsrError.STALE_CLIENT)]
    public async Task given_a_replica_that_detaches_its_link_when_fetched_should_read_from_the_primary_without_a_pause(
        int status)
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, [], (uint)status));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);

        using var reply = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);

        Assert.Equal(2, reply.Sections.Count);
        Assert.Equal(1, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(1, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.True(ReadsFromReplica(client));
    }

    /// <summary>
    ///     A replica that takes a read with more than the reply margin left and never answers it is paused, so the
    ///     next fetch reads from the primary instead of waiting out its deadline on the same replica.
    /// </summary>
    [Fact]
    public async Task given_a_replica_that_takes_a_read_and_never_answers_when_fetched_should_pause_it()
    {
        using var cluster = new RackCluster(_ => null);
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);

        var error = await Record.ExceptionAsync(async () => (await client.FetchMessagesAsync(Stream, Topic,
            Targets(0, 1), Consumer.New(4), 10, false, NoWait with { RequestTimeout = TimeSpan.FromMilliseconds(1_500) },
            token)).Dispose());
        using var next = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);

        Assert.True(error is null or IggyInvalidStatusCodeException { StatusCode: VsrError.TRANSIENT_NOT_ACCEPTED },
            error?.ToString());
        Assert.Equal(2, next.Sections.Count);
        Assert.Equal(1, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.False(ReadsFromReplica(client));
    }

    /// <summary>
    ///     A consumer group reads its offsets on the primary, so its fetch never goes to a replica, and a replica
    ///     that refuses every read is not paused by it.
    /// </summary>
    [Fact]
    public async Task given_a_group_fetch_when_fetched_should_read_from_the_primary_without_pausing_the_replica()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, [], VsrError.INVALID_COMMAND));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);

        using var reply = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.Group(4), 10, false,
            NoWait, token);

        Assert.Equal(2, reply.Sections.Count);
        Assert.Equal(0, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(1, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.True(ReadsFromReplica(client));
    }

    /// <summary>
    ///     A refusal of the topic or of the user, which the primary answers the same way, pauses only the partitions
    ///     of the fetch, so the replica still serves the other partitions in the rack.
    /// </summary>
    [Theory]
    [InlineData(VsrError.UNAUTHORIZED)]
    [InlineData(VsrError.STREAM_ID_NOT_FOUND)]
    [InlineData(VsrError.STREAM_NAME_NOT_FOUND)]
    [InlineData(VsrError.TOPIC_ID_NOT_FOUND)]
    [InlineData(VsrError.TOPIC_NAME_NOT_FOUND)]
    public async Task given_a_replica_that_refuses_the_topic_when_fetched_should_pause_only_its_partitions(int status)
    {
        using var cluster = new RackCluster(request => ReadFetch(request).Targets.Any(target => target.PartitionId == 0)
            ? Reply(request.Operation, [], (uint)status)
            : Reply(request.Operation, Sections(request)));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);

        using var refused = await client.FetchMessagesAsync(Stream, Topic, Targets(0), Consumer.New(4), 10, false,
            NoWait, token);
        using var served = await client.FetchMessagesAsync(Stream, Topic, Targets(1), Consumer.New(4), 10, false,
            NoWait, token);
        using var paused = await client.FetchMessagesAsync(Stream, Topic, Targets(0), Consumer.New(4), 10, false,
            NoWait, token);

        Assert.Equal(2, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(2, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
    }

    /// <summary>
    ///     A failed lookup keeps the racks and the in-sync replicas that the client knew, so the reads stay in the
    ///     rack, and the next lookup comes after a second instead of after the whole cache interval.
    /// </summary>
    [Fact]
    public async Task given_a_failed_rack_lookup_when_fetched_should_keep_the_last_racks_and_retry_after_a_second()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);
        RacksOf(client).ReleaseNodes();
        RacksOf(client).ReleaseTopic(Key);
        cluster.Lookups = (request, _) => Reply(request.Operation, [], VsrError.FEATURE_UNAVAILABLE);

        using var failed = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);
        cluster.Lookups = null;
        using var backingOff = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10,
            false, NoWait, token);
        var lookupsWhileBackingOff = (cluster.Requests(CommandCodes.GET_NODE_RACKS_CODE),
            cluster.Requests(CommandCodes.GET_PARTITIONS_CODE));
        await Task.Delay(TimeSpan.FromMilliseconds(RackCache.RACKS_RETRY_MS + 100), token);
        using var retried = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);

        Assert.Equal(3, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(0, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.Equal((2, 2), lookupsWhileBackingOff);
        Assert.Equal(3, cluster.Requests(CommandCodes.GET_NODE_RACKS_CODE));
        Assert.Equal(3, cluster.Requests(CommandCodes.GET_PARTITIONS_CODE));
    }

    /// <summary>
    ///     A metadata primary that never answers the rack lookup delays a fetch and a balanced send by the refresh
    ///     budget at most, after which both go on without racks, and the fetch reads from the primary.
    /// </summary>
    [Fact]
    public async Task given_a_silent_metadata_primary_when_fetching_and_sending_should_wait_for_the_racks_only_the_budget()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)));
        using var client = await cluster.ConnectAsync();
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        bounded.CancelAfter(TimeSpan.FromSeconds(5));
        cluster.Lookups = (_, _) => null;

        var fetchWatch = Stopwatch.StartNew();
        using var reply = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, bounded.Token);
        fetchWatch.Stop();
        RacksOf(client).ReleaseNodes();
        var sendWatch = Stopwatch.StartNew();
        await client.SendMessagesAsync(Stream, Topic, Kinds.Partitioning.None(),
            [new Messages.Message(Guid.NewGuid(), "rack"u8.ToArray())], bounded.Token);
        sendWatch.Stop();

        Assert.Equal(2, reply.Sections.Count);
        Assert.Equal(1, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.Equal(2, cluster.Requests(CommandCodes.GET_NODE_RACKS_CODE));
        Assert.InRange(fetchWatch.ElapsedMilliseconds, RackCache.RACKS_REFRESH_BUDGET_MS - 50, 2_500);
        Assert.InRange(sendWatch.ElapsedMilliseconds, RackCache.RACKS_REFRESH_BUDGET_MS - 50, 2_500);
    }

    /// <summary>
    ///     A client in a rack that no node has reads from the primaries, so it never lists the partitions.
    /// </summary>
    [Fact]
    public async Task given_a_rack_that_no_node_has_when_fetched_should_not_list_the_partitions()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)));
        using var client = await cluster.ConnectAsync(rack: "zone-x");
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);

        using var reply = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);

        Assert.Equal(1, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.Equal(1, cluster.Requests(CommandCodes.GET_NODE_RACKS_CODE));
        Assert.Equal(0, cluster.Requests(CommandCodes.GET_PARTITIONS_CODE));
        Assert.Equal(0, cluster.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
    }

    /// <summary>
    ///     A user that may not read the topic cannot list its in-sync replicas. The client warns once, because that
    ///     is why its rack does not work, and asks again only after the whole cache interval.
    /// </summary>
    [Fact]
    public async Task given_a_user_who_may_not_read_the_topic_when_its_racks_are_looked_up_should_warn_and_not_retry()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)));
        var (loggers, warnings) = CountingLogs(LogLevel.Warning);
        using var client = await cluster.ConnectAsync(loggers: loggers);
        var token = TestContext.Current.CancellationToken;
        cluster.Lookups = (request, answer) => request.Code == CommandCodes.GET_PARTITIONS_CODE
            ? Reply(request.Operation, [], VsrError.UNAUTHORIZED)
            : answer;
        var before = warnings();

        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);
        await Task.Delay(TimeSpan.FromMilliseconds(RackCache.RACKS_RETRY_MS + 100), token);
        using var reply = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);

        Assert.Equal(1, warnings() - before);
        Assert.Equal(1, cluster.Requests(CommandCodes.GET_PARTITIONS_CODE));
        Assert.Equal(1, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
    }

    /// <summary>
    ///     A caller that cancels while it looks the racks up gives the lookup back, so the next caller looks them up
    ///     at once instead of reading without racks for the whole cache interval.
    /// </summary>
    [Theory]
    [InlineData(CommandCodes.GET_NODE_RACKS_CODE)]
    [InlineData(CommandCodes.GET_PARTITIONS_CODE)]
    public async Task given_a_caller_that_cancels_a_rack_lookup_when_fetched_next_should_look_the_racks_up_again(
        int code)
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        var asked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.Lookups = (request, answer) =>
        {
            if (request.Code != code)
            {
                return answer;
            }
            asked.TrySetResult();
            return null;
        };
        using var canceled = CancellationTokenSource.CreateLinkedTokenSource(token);

        var abandoned = client.ReadinessGroupsAsync(Stream, Topic, [0, 1], canceled.Token);
        await asked.Task.WaitAsync(token);
        await canceled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => abandoned);
        cluster.Lookups = null;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);
        using var reply = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);

        Assert.Equal(2, cluster.Requests(code));
        Assert.Equal(1, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(0, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
    }

    /// <summary>
    ///     A replica whose link is not up is paused at once, and the fetch reads from the primary instead of waiting
    ///     for the link.
    /// </summary>
    [Fact]
    public async Task given_a_replica_whose_link_is_not_up_when_fetched_should_pause_it_and_read_from_the_primary()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)), localBinds: false);
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);

        using var reply = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);

        Assert.Equal(2, reply.Sections.Count);
        Assert.Equal(0, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(1, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.False(ReadsFromReplica(client));
    }

    /// <summary>
    ///     The fallback to the primary keeps the deferred slot that the fetch took before it tried the replica. Every
    ///     other slot is taken, and a caller waits for one while the replica fails, so a fallback that gave the slot
    ///     up would wait out its deadline.
    /// </summary>
    [Fact]
    public async Task given_a_replica_that_fails_the_read_when_falling_back_should_keep_the_deferred_slot()
    {
        var asked = new TaskCompletionSource<MockRequest>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cluster = new RackCluster(request =>
        {
            asked.TrySetResult(request);
            return null;
        });
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);
        var slots = DeferredSlots(client);
        for (var held = 1; held < DeferredPollOptions.MAX_PARKED_REQUESTS; held++)
        {
            await slots.WaitAsync(token);
        }

        var fetch = client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false, NoWait,
            token);
        var request = await asked.Task.WaitAsync(token);
        var waiting = slots.WaitAsync(token);
        await cluster.Local.AnswerParkedAsync(request, Reply(request.Operation, [], VsrError.INVALID_COMMAND));
        using var reply = await fetch;
        await waiting;
        slots.Release(DeferredPollOptions.MAX_PARKED_REQUESTS);

        Assert.Equal(2, reply.Sections.Count);
        Assert.Equal(1, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.False(ReadsFromReplica(client));
    }

    /// <summary>
    ///     A fetch made before the caller signed out and in again ends once it gets its deferred slot, also when the
    ///     new session already reads the topic from the replica, so it never reads under the session of the new
    ///     sign-in.
    /// </summary>
    [Fact]
    public async Task given_a_sign_in_while_a_fetch_waits_for_its_slot_when_admitted_should_end_it_without_reading()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);
        var slots = DeferredSlots(client);
        for (var held = 0; held < DeferredPollOptions.MAX_PARKED_REQUESTS; held++)
        {
            await slots.WaitAsync(token);
        }

        var fetch = client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false, NoWait,
            token);
        await client.LogoutUserAsync(token);
        await client.LoginUserAsync("user", "secret", token);
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);
        Assert.NotNull(await ReplicaLinkAsync(client, 1, token));
        slots.Release(DeferredPollOptions.MAX_PARKED_REQUESTS);
        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => fetch);

        Assert.Equal(VsrError.UNAUTHENTICATED, error.StatusCode);
        Assert.False(error.FromServer);
        Assert.Equal(0, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(0, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.True(ReadsFromReplica(client));
    }

    /// <summary>
    ///     A disconnect and a session recovery drop the link of every replica, which says nothing of the replica in
    ///     the rack, so a read that finds its link gone for either does not pause the replica. The disconnect ends
    ///     the read, and the recovery leaves it to the primary path.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task given_a_disconnect_or_a_session_recovery_when_reading_from_a_replica_should_not_pause_it(
        bool recovers)
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;
        if (recovers)
        {
            await (ValueTask)typeof(TcpMessageStream)
                .GetMethod("ResetConsensusSessionAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(client, [null, false, null, true, false])!;
        }
        else
        {
            await client.DisconnectAsync();
        }

        var targets = Targets(0, 1);
        var body = TcpContracts.FetchMessages(Consumer.New(4), Stream, Topic, NoWait, 10, false, NoWait.MaxBytes,
            targets);
        var fetchFromReplica = typeof(TcpMessageStream)
            .GetMethod("FetchFromReplicaAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        FetchedMessages? read = null;
        var error = await Record.ExceptionAsync(async () => read = await (Task<FetchedMessages?>)fetchFromReplica
            .Invoke(client, [(byte)1, Key, targets, body, Environment.TickCount64 + 5_000, generation, token])!);

        Assert.Null(read);
        Assert.Equal(recovers ? null : typeof(NotConnectedException), error?.GetType());
        Assert.Equal(0, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.True(ReadsFromReplica(client));
    }

    /// <summary>
    ///     A fetch left with less than the reply margin once its rack lookups are done ends in the client as the
    ///     primary path ends it, so the replica neither refuses the read nor gets paused for it.
    /// </summary>
    [Fact]
    public async Task given_a_fetch_left_with_less_than_the_reply_margin_when_reading_from_a_replica_should_not_send_it()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);
        RacksOf(client).ReleaseNodes();
        cluster.Lookups = (_, _) => null;

        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(async () => (await client
            .FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
                NoWait with { RequestTimeout = TimeSpan.FromMilliseconds(1_200) }, token)).Dispose());

        Assert.Equal(VsrError.TRANSIENT_NOT_ACCEPTED, error.StatusCode);
        Assert.False(error.FromServer);
        Assert.Equal(0, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(0, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.True(ReadsFromReplica(client));
    }

    /// <summary>
    ///     A client without a rack asks for no racks, no in-sync replicas and no read from a replica, and its
    ///     balanced sends go round robin over every partition.
    /// </summary>
    [Fact]
    public async Task given_no_rack_when_fetching_and_sending_should_ask_no_replica_and_spread_the_sends()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)),
            partition => partition is 0 or 2 ? (byte)1 : (byte)2, partitionsCount: 4);
        using var client = await cluster.ConnectAsync(rack: null);
        var token = TestContext.Current.CancellationToken;

        var groups = await client.ReadinessGroupsAsync(Stream, Topic, [0, 1, 2, 3], token);
        using var reply = await client.FetchMessagesAsync(Stream, Topic, Targets(1, 3), Consumer.New(4), 10, false,
            NoWait, token);
        for (var send = 0; send < 4; send++)
        {
            await client.SendMessagesAsync(Stream, Topic, Kinds.Partitioning.None(),
                [new Messages.Message(Guid.NewGuid(), "rack"u8.ToArray())], token);
        }

        Assert.Equal<IReadOnlyList<uint>>([[0u, 2u], [1u, 3u]], groups);
        Assert.Equal(1, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.Equal(new uint[] { 0, 1, 2, 3 }, cluster.SentPartitions);
        Assert.Equal(0, cluster.Requests(CommandCodes.GET_NODE_RACKS_CODE));
        Assert.Equal(0, cluster.Requests(CommandCodes.GET_PARTITIONS_CODE));
        Assert.Equal(0, cluster.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
    }

    /// <summary>
    ///     A section that the replica refuses pauses only its partition, and its route stays, because its primary
    ///     did not move.
    /// </summary>
    [Fact]
    public async Task given_a_section_the_replica_refuses_when_fetched_should_pause_only_its_partition()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation,
            FetchBody(EmptySection(0, 0, Route), EmptySection(1, 0, default, VsrError.NOT_PRIMARY))));
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);

        using var refused = await client.FetchMessagesAsync(Stream, Topic, Targets(0, 1), Consumer.New(4), 10, false,
            NoWait, token);
        var lookups = cluster.RouteLookups;
        (await client.FetchMessagesAsync(Stream, Topic, Targets(0), Consumer.New(4), 10, false, NoWait, token))
            .Dispose();
        (await client.FetchMessagesAsync(Stream, Topic, Targets(1), Consumer.New(4), 10, false, NoWait, token))
            .Dispose();

        Assert.Equal((uint)VsrError.NOT_PRIMARY, refused.Sections[1].Status);
        Assert.Equal(2, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.Equal(1, cluster.Primary.Requests(CommandCodes.FETCH_MESSAGES_CODE));
        Assert.Equal(lookups, cluster.RouteLookups);
    }

    /// <summary>
    ///     A balanced send cycles over the partitions whose primary is in the rack and those whose primary the client
    ///     has not seen, so a send learns it. Once the send to partition 3 learns that its primary is out of the rack,
    ///     the sends cycle over partitions 0 and 2 only.
    /// </summary>
    [Fact]
    public async Task given_primaries_in_the_rack_when_sending_balanced_should_prefer_their_partitions()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)),
            partition => partition is 0 or 2 ? (byte)1 : (byte)2, partitionsCount: 4);
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1, 2], token);

        for (var send = 0; send < 4; send++)
        {
            await client.SendMessagesAsync(Stream, Topic, Kinds.Partitioning.None(),
                [new Messages.Message(Guid.NewGuid(), "rack"u8.ToArray())], token);
        }

        Assert.Equal(new uint[] { 0, 2, 3, 2 }, cluster.SentPartitions);
    }

    /// <summary>
    ///     A cached primary that no reply of its partition confirmed within the racks TTL counts as unknown, so a
    ///     balanced send learns where a partition went, also one that moved into the rack meanwhile.
    /// </summary>
    [Fact]
    public void given_a_primary_older_than_the_racks_ttl_when_balancing_should_count_it_unknown()
    {
        var racks = Racks();
        const long now = RackCache.RACKS_TTL_MS + 1;

        var partitions = racks.BalancedPartitions(Rack, Key, 3, now, partition => partition switch
        {
            0 => ((byte)1, now),
            1 => (Primary, 0),
            _ => ((byte)3, now)
        });

        Assert.Equal(new uint[] { 0, 1 }, partitions);
    }

    /// <summary>
    ///     Once every cached primary is older than the racks TTL, the balanced sends spread over all partitions, and
    ///     each reply confirms the primary of its own partition, so the sends come back to the rack.
    /// </summary>
    [Fact]
    public async Task given_aged_routes_when_sending_balanced_should_confirm_each_primary_by_its_own_reply()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)),
            partition => partition is 0 or 2 ? (byte)1 : (byte)2, partitionsCount: 4);
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1, 2, 3], token);
        AgeRoutes(client, RackCache.RACKS_TTL_MS + 1);

        for (var send = 0; send < 8; send++)
        {
            await client.SendMessagesAsync(Stream, Topic, Kinds.Partitioning.None(),
                [new Messages.Message(Guid.NewGuid(), "rack"u8.ToArray())], token);
        }

        Assert.Equal(new uint[] { 0, 1, 3, 2, 0, 2, 0, 2 }, cluster.SentPartitions);
    }

    /// <summary>
    ///     A route that a fetch refused as not primary marked stale counts as unknown within the racks TTL, as a route
    ///     of an earlier session does, so a balanced send goes to its partition again and learns where its primary
    ///     went, also into the rack.
    /// </summary>
    [Fact]
    public async Task given_a_route_refused_as_not_primary_when_sending_balanced_should_count_its_primary_unknown()
    {
        using var cluster = new RackCluster(request => Reply(request.Operation, Sections(request)),
            partition => partition is 0 or 2 ? (byte)1 : (byte)2, partitionsCount: 4);
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1, 2, 3], token);
        RefuseAsNotPrimary(client, 1);

        for (var send = 0; send < 4; send++)
        {
            await client.SendMessagesAsync(Stream, Topic, Kinds.Partitioning.None(),
                [new Messages.Message(Guid.NewGuid(), "rack"u8.ToArray())], token);
        }

        Assert.Equal(new uint[] { 0, 1, 0, 2 }, cluster.SentPartitions);
    }

    /// <summary>
    ///     The destinations of a topic move when a lookup stores other node racks or other in-sync replicas of the
    ///     topic, and when the targets of one fetch no longer share the node that reads them. A refresh that finds the
    ///     same racks leaves them, so a reader groups its partitions again only after a change.
    /// </summary>
    [Fact]
    public void given_rack_lookups_and_fetches_when_their_read_nodes_change_should_move_the_destinations_only_then()
    {
        var racks = Racks();
        var initial = racks.DestinationsGeneration(Key);

        racks.SetNodes(new Dictionary<byte, string> { [0] = "zone-b", [1] = Rack, [2] = Rack, [3] = "zone-c" });
        racks.SetTopic(Key, InSync(_ => [0, 1, 2, 3]));
        Assert.Equal((byte)1, racks.SharedReadNode(Rack, Key, [0, 2], [Primary, Primary], 0));
        Assert.Equal(initial, racks.DestinationsGeneration(Key));

        racks.SetTopic(Key, InSync(partition => partition == 2 ? [0, 3] : [0, 1, 2, 3]));
        var outOfSync = racks.DestinationsGeneration(Key);
        Assert.NotEqual(initial, outOfSync);

        Assert.Null(racks.SharedReadNode(Rack, Key, [0, 2], [Primary, Primary], 0));
        var split = racks.DestinationsGeneration(Key);
        Assert.NotEqual(outOfSync, split);

        racks.SetNodes(new Dictionary<byte, string> { [0] = "zone-b", [1] = Rack, [2] = "zone-c", [3] = "zone-c" });
        Assert.NotEqual(split, racks.DestinationsGeneration(Key));
    }

    /// <summary>
    ///     A reader groups the partitions of one primary that its replica in the rack reads. Once one of them leaves
    ///     the in-sync replicas there, a fetch of the whole group would read from the primary, so the reader groups
    ///     them again, and the other partitions read from the replica.
    /// </summary>
    [Fact]
    public async Task given_a_partition_that_loses_its_replica_in_the_rack_when_reading_should_regroup_the_others_on_it()
    {
        var replicaReads = new ConcurrentQueue<uint[]>();
        MockNode? replica = null;
        using var cluster = new RackCluster(request =>
        {
            replicaReads.Enqueue([.. ReadFetch(request).Targets.Select(target => target.PartitionId).Order()]);
            // An empty read answered at once has the reader read again at once, which would load the other tests.
            var reply = Reply(request.Operation, Sections(request));
            _ = Task.Delay(EmptyReadPause).ContinueWith(_ => replica!.AnswerParkedAsync(request, reply),
                TaskScheduler.Default);
            return null;
        });
        replica = cluster.Local;
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await using var reader = await client.Reader(Stream, Topic, Consumer.New(1))
            .WithPartitions(0, 1, 2).WithStart(PollingStrategy.Offset(0))
            .WithOptions(new PollOptions { Count = 2, MaxWait = TimeSpan.FromMilliseconds(100) })
            .BuildAsync(token);
        await UntilAsync(() => replicaReads.Any(read => read.SequenceEqual(new uint[] { 0, 1, 2 })));

        RacksOf(client).SetTopic(Key, InSync(partition => partition == 1 ? [2, 0] : [2, 1, 0]));
        replicaReads.Clear();

        await UntilAsync(() => replicaReads.Any(read => read.SequenceEqual(new uint[] { 0, 2 })));
    }

    private static RackCache Racks()
    {
        var racks = new RackCache();
        racks.SetNodes(new Dictionary<byte, string> { [0] = "zone-b", [1] = Rack, [2] = Rack, [3] = "zone-c" });
        racks.SetTopic(Key, InSync(_ => [0, 1, 2, 3]));
        return racks;
    }

    /// <summary>The in-sync replicas of partitions 0 to 3 that <paramref name="membersOf" /> names.</summary>
    private static Dictionary<uint, IReadOnlyList<byte>> InSync(Func<uint, IReadOnlyList<byte>> membersOf) =>
        Enumerable.Range(0, 4).ToDictionary(partition => (uint)partition, partition => membersOf((uint)partition));

    /// <summary>Marks the route of <paramref name="partition" /> stale, as a fetch section refused as not primary does.</summary>
    private static void RefuseAsNotPrimary(TcpMessageStream client, uint partition) => typeof(TcpMessageStream)
        .GetMethod("RemoveFetchRoutes", BindingFlags.Instance | BindingFlags.NonPublic)!
        .Invoke(client, [Stream, Topic, new[] { partition }]);

    private static async Task UntilAsync(Func<bool> predicate)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        while (!predicate())
        {
            await Task.Delay(5, timeout.Token);
        }
    }

    private static byte[] ReadNodes(RackCache racks, string rack, uint[] partitions, byte primary, long now)
    {
        var nodes = Enumerable.Repeat(primary, partitions.Length).ToArray();
        racks.ReadNodes(rack, Key, partitions, nodes, now);
        return nodes;
    }

    /// <summary>Whether the client reads partition 0, whose primary is node 2, from node 1: neither is paused.</summary>
    private static bool ReadsFromReplica(TcpMessageStream client)
    {
        var nodes = new byte[] { 2 };
        RacksOf(client).ReadNodes(Rack, Key, [0], nodes, Environment.TickCount64);
        return nodes[0] == 1;
    }

    private static RackCache RacksOf(TcpMessageStream client) => (RackCache)typeof(TcpMessageStream)
        .GetField("_racks", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;

    private static SemaphoreSlim DeferredSlots(TcpMessageStream client) => (SemaphoreSlim)typeof(TcpMessageStream)
        .GetField("_deferredRequests", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;

    /// <summary>The link to <paramref name="replica" /> once it is up, or null when it failed.</summary>
    private static Task<VsrConnection?> ReplicaLinkAsync(TcpMessageStream client, byte replica,
        CancellationToken token) => (Task<VsrConnection?>)typeof(TcpMessageStream)
        .GetMethod("FindReadyReplicaAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
        .Invoke(client, [replica, token])!;

    /// <summary>
    ///     Makes every cached route of the client look as if its primary was last confirmed that long ago.
    /// </summary>
    private static void AgeRoutes(TcpMessageStream client, long ageMs)
    {
        var routes = (IDictionary)typeof(TcpMessageStream)
            .GetField("_partitionRoutes", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;
        foreach (var route in routes.Values)
        {
            route!.GetType().GetField("ConfirmedAt", BindingFlags.Instance | BindingFlags.NonPublic)!
                .SetValue(route, Environment.TickCount64 - ageMs);
        }
    }

    /// <summary>A logger factory whose every logger counts the entries it gets at <paramref name="level" />.</summary>
    private static (ILoggerFactory Loggers, Func<int> Count) CountingLogs(LogLevel level)
    {
        var logger = new Mock<ILogger>();
        logger.Setup(log => log.IsEnabled(It.IsAny<LogLevel>())).Returns(true);
        var loggers = new Mock<ILoggerFactory>();
        loggers.Setup(factory => factory.CreateLogger(It.IsAny<string>())).Returns(logger.Object);
        return (loggers.Object, () => logger.Invocations.Count(call => call.Method.Name == nameof(ILogger.Log)
            && call.Arguments[0] is LogLevel entry && entry == level));
    }

    private static (uint PartitionId, PollingStrategy Strategy)[] Targets(params uint[] partitions) =>
        [.. partitions.Select(partition => (partition, PollingStrategy.Offset(0).WithContext(Route)))];

    private static byte[] Sections(MockRequest request) =>
        FetchBody([.. ReadFetch(request).Targets.Select(target => EmptySection(target.PartitionId, 0, Route))]);

    private static byte[] NodeRacksBody(params (byte Node, string Rack)[] nodes)
    {
        var body = new List<byte> { (byte)nodes.Length };
        foreach (var (node, rack) in nodes)
        {
            body.Add(node);
            body.Add((byte)Encoding.UTF8.GetByteCount(rack));
            body.AddRange(Encoding.UTF8.GetBytes(rack));
        }
        return [.. body];
    }

    /// <summary>
    ///     Node 0 in zone-b leads the metadata, node 1 is in zone-a and node 2 in zone-b. Node 2 is the primary of
    ///     every partition unless <c>primaryOf</c> says otherwise. Each partition is in sync on nodes 2, 1 and 0,
    ///     except partition 3, which is in sync on node 2 only. Without <c>localBinds</c>, node 1 leaves every bind
    ///     unanswered, so its link never comes up.
    /// </summary>
    private sealed class RackCluster : IDisposable
    {
        internal readonly MockNode Coordinator = new();
        internal readonly MockNode Local = new();
        internal readonly MockNode Primary = new();
        private readonly List<uint> _sent = [];

        internal RackCluster(Func<MockRequest, byte[]?> onReplicaFetch, Func<uint, byte>? primaryOf = null,
            uint partitionsCount = 4, bool localBinds = true)
        {
            primaryOf ??= _ => 2;
            Coordinator.Serve(request => request.Code is CommandCodes.GET_NODE_RACKS_CODE
                or CommandCodes.GET_PARTITIONS_CODE && Lookups is { } lookups
                    ? lookups(request, Answer(request, true))
                    : Answer(request, true));
            Local.Serve(request => request.Code switch
            {
                CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE => onReplicaFetch(request),
                // The server answers no cancel of a deferred request.
                CommandCodes.CANCEL_DEFERRED_REQUEST_CODE => null,
                BIND_SESSION_CODE when !localBinds => null,
                _ => Answer(request, false)
            });
            Primary.Serve(request => Answer(request, false));
            return;

            byte[] Answer(MockRequest request, bool coordinator)
            {
                switch (request.Code)
                {
                    case GET_CLUSTER_METADATA_CODE:
                        return Roster(request);
                    case CommandCodes.GET_PARTITION_ROUTE_CODE or CommandCodes.GET_PARTITION_EPOCH_ROUTE_CODE:
                        return RouteReply(request, Route, primaryOf(RoutedPartition(request)), partitionsCount);
                    case CommandCodes.GET_NODE_RACKS_CODE:
                        return Reply(request.Operation, NodeRacksBody((0, "zone-b"), (1, Rack), (2, "zone-b")));
                    case CommandCodes.GET_PARTITIONS_CODE:
                        return Reply(request.Operation, PartitionsPage(partitionsCount));
                    case CommandCodes.FETCH_MESSAGES_CODE:
                        return Reply(request.Operation, Sections(request));
                    case BIND_SESSION_CODE:
                        return BindingReply(request);
                }
                if (request.Operation == (byte)VsrOperation.SendMessages)
                {
                    lock (_sent)
                    {
                        _sent.Add(SendPartition(request.Body));
                    }
                    return Reply(request.Operation, new byte[4]);
                }
                return !coordinator && request.Operation == OPERATION_REGISTER
                    ? Reply(request.Operation, [], VsrError.UNAUTHENTICATED)
                    : MockFrames.Answer(request);
            }
        }

        /// <summary>
        ///     Answers each rack lookup in place of the metadata primary, from the request and the answer it would
        ///     get, or returns null to leave it unanswered.
        /// </summary>
        internal volatile Func<MockRequest, byte[], byte[]?>? Lookups;

        internal uint[] SentPartitions
        {
            get
            {
                lock (_sent)
                {
                    return [.. _sent];
                }
            }
        }

        internal int RouteLookups => Requests(CommandCodes.GET_PARTITION_ROUTE_CODE)
            + Requests(CommandCodes.GET_PARTITION_EPOCH_ROUTE_CODE);

        /// <summary>How many requests with the given command code the three nodes answered together.</summary>
        internal int Requests(int code) => new[] { Coordinator, Local, Primary }.Sum(node => node.Requests(code));

        internal async Task<TcpMessageStream> ConnectAsync(string? rack = Rack, ILoggerFactory? loggers = null)
        {
            var client = new TcpMessageStream(new IggyClientConfigurator
            {
                BaseAddress = $"127.0.0.1:{Coordinator.Port}",
                Protocol = Protocol.Tcp,
                HeartbeatInterval = TimeSpan.FromHours(1),
                ClientRack = rack
            }, loggers ?? NullLoggerFactory.Instance);
            await client.ConnectAsync(TestContext.Current.CancellationToken);
            await client.LoginUserAsync("user", "secret", TestContext.Current.CancellationToken);
            return client;
        }

        public void Dispose()
        {
            Coordinator.Dispose();
            Local.Dispose();
            Primary.Dispose();
        }

        private byte[] Roster(MockRequest request)
        {
            var roster = new List<byte>();
            WriteString(roster, "cluster");
            roster.AddRange(BitConverter.GetBytes(3u));
            WriteNode(roster, Coordinator.Port, true);
            WriteNode(roster, Local.Port, false, 1);
            WriteNode(roster, Primary.Port, false, 2);
            return Reply(request.Operation, [.. roster]);
        }

        private static byte[] PartitionsPage(uint count)
        {
            var page = new List<byte> { 0 };
            page.AddRange(BitConverter.GetBytes(count));
            for (var partition = 0u; partition < count; partition++)
            {
                page.AddRange(BinaryFactory.CreatePartitionPayload(partition, 0, 1, 0, 0, 0, Route, [0, 1, 2],
                    partition == 3 ? [2] : [2, 1, 0]));
            }
            return [.. page];
        }

        /// <summary>A SendMessages body: [metadata length u32][stream id][topic id][partitioning].</summary>
        private static uint SendPartition(byte[] body)
        {
            var position = sizeof(uint);
            for (var identifier = 0; identifier < 2; identifier++)
            {
                position += 2 + body[position + 1];
            }
            return BinaryPrimitives.ReadUInt32LittleEndian(body.AsSpan(position + 2));
        }

        private static uint RoutedPartition(MockRequest request) =>
            BinaryPrimitives.ReadUInt32LittleEndian(request.Body.AsSpan(request.Body.Length - sizeof(uint)));

        private static byte[] BindingReply(MockRequest request)
        {
            var position = 4;
            for (var index = 0; index < 2; index++)
            {
                position += 1 + request.Body[position];
            }
            var session = BinaryPrimitives.ReadUInt64LittleEndian(request.Body.AsSpan(position + 16));
            return Reply(request.Operation, RegisterBody(session)[4..]);
        }
    }
}
