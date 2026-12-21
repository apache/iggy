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
using System.Reflection;
using System.Text;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Kinds;
using Apache.Iggy.Tests.Utils;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging.Abstractions;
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
    ///     A replica that stays silent until the deadline of the fetch is not paused, because a primary as slow would
    ///     fail the same read. The fallback gets what the deadline leaves, which is at most a few milliseconds.
    /// </summary>
    [Fact]
    public async Task given_a_replica_silent_past_the_deadline_when_fetched_should_not_pause_it()
    {
        using var cluster = new RackCluster(_ => null);
        using var client = await cluster.ConnectAsync();
        var token = TestContext.Current.CancellationToken;
        await client.ReadinessGroupsAsync(Stream, Topic, [0, 1], token);

        var error = await Record.ExceptionAsync(async () => (await client.FetchMessagesAsync(Stream, Topic,
            Targets(0, 1), Consumer.New(4), 10, false, NoWait with { RequestTimeout = TimeSpan.FromMilliseconds(1_500) },
            token)).Dispose());

        Assert.True(error is null or IggyInvalidStatusCodeException { StatusCode: VsrError.TRANSIENT_NOT_ACCEPTED },
            error?.ToString());
        Assert.Equal(1, cluster.Local.Requests(CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE));
        Assert.True(ReadsFromReplica(client));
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
        var slots = (SemaphoreSlim)typeof(TcpMessageStream)
            .GetField("_deferredRequests", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;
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

    private static RackCache Racks()
    {
        var racks = new RackCache();
        racks.SetNodes(new Dictionary<byte, string> { [0] = "zone-b", [1] = Rack, [2] = Rack, [3] = "zone-c" });
        racks.SetTopic(Key, Enumerable.Range(0, 4)
            .ToDictionary(partition => (uint)partition, IReadOnlyList<byte> (_) => [0, 1, 2, 3]));
        return racks;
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
        var racks = (RackCache)typeof(TcpMessageStream)
            .GetField("_racks", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;
        var nodes = new byte[] { 2 };
        racks.ReadNodes(Rack, Key, [0], nodes, Environment.TickCount64);
        return nodes[0] == 1;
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
            Coordinator.Serve(request => Answer(request, true));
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

        internal async Task<TcpMessageStream> ConnectAsync(string? rack = Rack)
        {
            var client = new TcpMessageStream(new IggyClientConfigurator
            {
                BaseAddress = $"127.0.0.1:{Coordinator.Port}",
                Protocol = Protocol.Tcp,
                HeartbeatInterval = TimeSpan.FromHours(1),
                ClientRack = rack
            }, NullLoggerFactory.Instance);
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
