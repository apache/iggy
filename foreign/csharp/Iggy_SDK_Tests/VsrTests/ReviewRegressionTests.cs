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
using System.Collections.Concurrent;
using System.Net;
using System.Text;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Kinds;
using Apache.Iggy.Messages;
using Apache.Iggy.Publishers;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using static Apache.Iggy.Tests.VsrTests.MockFrames;
using Partitioning = Apache.Iggy.Kinds.Partitioning;

namespace Apache.Iggy.Tests.VsrTests;

public sealed class ReviewRegressionTests
{
    private static readonly Identifier Stream = Identifier.Numeric(1);
    private static readonly Identifier Topic = Identifier.Numeric(2);

    [Fact]
    public async Task given_two_disagreeing_cached_routes_when_sending_keyed_message_should_terminate_and_send_once()
    {
        var token = TestContext.Current.CancellationToken;
        var key = Partitioning.EntityIdString("order-key-42");
        var hash = System.IO.Hashing.XxHash32.HashToUInt32(key.Bytes);
        var partFor3 = hash % 3;
        var partFor4 = hash % 4;
        if (partFor3 == partFor4)
        {
            key = Partitioning.EntityIdString("order-key-99");
            hash = System.IO.Hashing.XxHash32.HashToUInt32(key.Bytes);
            partFor3 = hash % 3;
            partFor4 = hash % 4;
        }
        Assert.NotEqual(partFor3, partFor4);

        var sends = new ConcurrentQueue<uint>();
        using var node = new MockNode();
        node.Serve(request =>
        {
            if (request.Code == GET_CLUSTER_METADATA_CODE)
            {
                return StandaloneRoster(node.Port);
            }
            if (request.Code == CommandCodes.GET_PARTITION_ROUTE_CODE)
            {
                var pid = BinaryPrimitives.ReadUInt32LittleEndian(request.Body.AsSpan(request.Body.Length - 4));
                var count = pid == partFor3 ? 4u : 3u;
                var op = pid == partFor3 ? 10ul : 5ul;
                return RouteReply(request, new PartitionContext(100 + pid, 0, op), 0, partitionsCount: count);
            }
            if (request.Operation == (byte)VsrOperation.SendMessages)
            {
                var pid = BinaryPrimitives.ReadUInt32LittleEndian(request.Body.AsSpan(18, 4));
                sends.Enqueue(pid);
                return Reply(request.Operation, new byte[4]);
            }
            return Answer(request);
        });

        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp,
            HeartbeatInterval = TimeSpan.FromHours(1)
        }, NullLoggerFactory.Instance);
        await client.ConnectAsync(token);
        await client.LoginUserAsync("user", "secret", token);

        // Prime both disagreeing routes in the cache (one with op=5 count=3, one with op=10 count=4).
        await client.SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(partFor3),
            new Message(Guid.NewGuid(), "a"u8.ToArray()), token);
        await client.SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(partFor4),
            new Message(Guid.NewGuid(), "b"u8.ToArray()), token);

        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(5));
        await client.SendMessagesAsync(Stream, Topic, key,
            new Message(Guid.NewGuid(), "c"u8.ToArray()), limit.Token);

        Assert.False(limit.IsCancellationRequested);
        Assert.Equal(partFor4, sends.Last());
    }

    [Fact]
    public void given_a_partition_count_floor_when_lagging_count_arrives_should_cache_floor_and_clear_only_on_delete()
    {
        var state = new ConsumerGroupClientState();
        var topic = new TopicKey(Stream, Topic);

        Assert.Equal(4u, state.SetPartitionCount(topic, 4, metadataOp: 20));
        state.InvalidateTopic(topic);
        Assert.Null(state.PartitionCount(topic));

        // Lagging metadata op (10 < 20) must return floor (4) AND cache it so subsequent lookups hit cache.
        var (effective, effectiveOp) = state.SetPartitionCountWithOp(topic, 2, metadataOp: 10);
        Assert.Equal(4u, effective);
        Assert.Equal(20ul, effectiveOp);
        Assert.Equal(4u, state.PartitionCount(topic));

        // InvalidateTopicDiscovery() without clearFloors keeps the floor active (resize path).
        state.InvalidateTopicDiscovery();
        Assert.Equal(4u, state.SetPartitionCount(topic, 2, metadataOp: 10));

        // InvalidateTopicDiscovery(clearFloors: true) clears the floor (delete stream/topic path).
        state.InvalidateTopicDiscovery(clearFloors: true);
        Assert.Equal(2u, state.SetPartitionCount(topic, 2, metadataOp: 10));
    }

    [Fact]
    public async Task given_a_recreated_topic_with_cached_routes_when_sending_balanced_should_invalidate_all_topic_routes_and_succeed()
    {
        var token = TestContext.Current.CancellationToken;
        var recreated = 0;
        var sends = new ConcurrentQueue<(uint PartitionId, ulong Incarnation)>();
        using var node = new MockNode();
        node.Serve(request =>
        {
            if (request.Code == GET_CLUSTER_METADATA_CODE)
            {
                return StandaloneRoster(node.Port);
            }
            if (request.Code == CommandCodes.GET_PARTITION_ROUTE_CODE)
            {
                var pid = BinaryPrimitives.ReadUInt32LittleEndian(request.Body.AsSpan(request.Body.Length - 4));
                var isNew = Volatile.Read(ref recreated) == 1;
                var incarnation = isNew ? 200ul + pid : 100ul + pid;
                var op = isNew ? 20ul : 10ul;
                return RouteReply(request, new PartitionContext(incarnation, 0, op), 0, partitionsCount: 2);
            }
            if (request.Operation == (byte)VsrOperation.SendMessages)
            {
                var pid = BinaryPrimitives.ReadUInt32LittleEndian(request.Body.AsSpan(18, 4));
                sends.Enqueue((pid, request.Context.Incarnation));
                if (Volatile.Read(ref recreated) == 1 && request.Context.Incarnation < 200)
                {
                    return Reply(request.Operation, [], VsrError.HISTORY_UNAVAILABLE);
                }
                return Reply(request.Operation, new byte[4]);
            }
            return Answer(request);
        });

        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp,
            HeartbeatInterval = TimeSpan.FromHours(1)
        }, NullLoggerFactory.Instance);
        await client.ConnectAsync(token);
        await client.LoginUserAsync("user", "secret", token);

        // Cache BOTH partition 0 and partition 1 routes from the old topic.
        await client.SendMessagesAsync(Stream, Topic, Partitioning.None(),
            new Message(Guid.NewGuid(), "old-0"u8.ToArray()), token);
        await client.SendMessagesAsync(Stream, Topic, Partitioning.None(),
            new Message(Guid.NewGuid(), "old-1"u8.ToArray()), token);

        // Another client recreates the topic; balanced send hits 87 on partition 0, must drop partition 1's stale
        // cached route too and succeed on the first SendMessagesAsync call.
        Volatile.Write(ref recreated, 1);
        await client.SendMessagesAsync(Stream, Topic, Partitioning.None(),
            new Message(Guid.NewGuid(), "new-1"u8.ToArray()), token);

        var last = sends.Last();
        Assert.True(last.Incarnation >= 200, $"Expected new topic incarnation >= 200, got {last.Incarnation}.");
    }

    [Fact]
    public async Task given_a_shared_client_when_connect_queues_behind_explicit_login_should_succeed_without_unauthenticated()
    {
        var token = TestContext.Current.CancellationToken;
        var loginHeld = new TaskCompletionSource<MockRequest>(TaskCreationOptions.RunContinuationsAsynchronously);
        var loginCount = 0;
        using var node = new MockNode();
        node.Serve(request =>
        {
            if (request.Code == GET_CLUSTER_METADATA_CODE)
            {
                return StandaloneRoster(node.Port);
            }
            if (request.Operation == (byte)VsrOperation.Register && Interlocked.Increment(ref loginCount) == 2)
            {
                loginHeld.TrySetResult(request);
                return null;
            }
            return Answer(request);
        });

        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp,
            HeartbeatInterval = TimeSpan.FromHours(1)
        }, NullLoggerFactory.Instance);
        await client.ConnectAsync(token);
        await client.LoginUserAsync("user", "secret", token);

        var explicitLogin = client.LoginUserAsync("user", "secret", token);
        var parkedLogin = await loginHeld.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        // A second component (e.g. consumer.InitAsync) calls ConnectAsync while LoginUserAsync holds _connectGate.
        var queuedConnect = client.ConnectAsync(token);
        await Task.Delay(30, token);
        Assert.False(queuedConnect.IsCompleted);

        await node.AnswerParkedAsync(parkedLogin, Answer(parkedLogin));
        await explicitLogin.WaitAsync(TimeSpan.FromSeconds(5), token);
        await queuedConnect.WaitAsync(TimeSpan.FromSeconds(5), token);
        Assert.Equal(ConnectionState.Authenticated, client.State);
    }

    [Fact]
    public async Task given_default_max_retries_zero_when_session_recovery_loops_during_outage_should_allow_manual_connect()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        var evictOnce = 0;
        var down = 0;
        node.Serve(request =>
        {
            if (request.Code == PING_CODE && Interlocked.Exchange(ref evictOnce, 0) == 1)
            {
                Volatile.Write(ref down, 1);
                return BuildEviction(EvictionReason.SessionError);
            }
            if (Volatile.Read(ref down) == 1)
            {
                throw new IOException("outage");
            }
            return request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request);
        });

        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp,
            HeartbeatInterval = TimeSpan.FromMilliseconds(200),
            ReconnectionSettings = new ReconnectionSettings
            {
                Enabled = true,
                MaxRetries = 0,
                InitialDelay = TimeSpan.FromMilliseconds(150),
                MaxDelay = TimeSpan.FromMilliseconds(150),
                WaitAfterReconnect = TimeSpan.Zero
            }
        }, NullLoggerFactory.Instance);
        await client.ConnectAsync(token);
        await client.LoginUserAsync("user", "secret", token);

        Volatile.Write(ref evictOnce, 1);
        await Assert.ThrowsAnyAsync<Exception>(() => client.PingAsync(token));

        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (client.State != ConnectionState.Disconnected && DateTime.UtcNow < deadline)
        {
            await Task.Delay(10, token);
        }

        // Bring node back and issue manual ConnectAsync: must not be blocked forever by MaxRetries == 0 recovery.
        Volatile.Write(ref down, 0);
        await client.ConnectAsync(token).WaitAsync(TimeSpan.FromSeconds(5), token);
        Assert.Equal(ConnectionState.Authenticated, client.State);
    }

    [Fact]
    public async Task given_http_pre_send_network_errors_when_sending_should_not_wrap_as_outcome_unknown()
    {
        var token = TestContext.Current.CancellationToken;
        foreach (var errorKind in new[]
                 {
                     HttpRequestError.NameResolutionError,
                     HttpRequestError.SecureConnectionError,
                     HttpRequestError.ProxyTunnelError
                 })
        {
            var handler = new ScriptedHttpHandler((req, _) =>
            {
                if (req.Method == HttpMethod.Get)
                {
                    return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new StringContent(
                            """{"id":2,"name":"t","created_at":0,"size":0,"messages_count":0,"partitions_count":1,"partitions":[]}""",
                            Encoding.UTF8, "application/json")
                    });
                }
                throw new HttpRequestException(errorKind, "pre-send failure");
            });
            using var httpClient = new HttpClient(handler) { BaseAddress = new Uri("http://localhost:3000") };
            using var client = new HttpMessageStream(httpClient);

            var thrown = await Assert.ThrowsAsync<HttpRequestException>(() => client.SendMessagesAsync(
                Stream, Topic, Partitioning.PartitionId(0), [new Message(Guid.NewGuid(), "a"u8.ToArray())], token));
            Assert.Equal(errorKind, thrown.HttpRequestError);
        }
    }

    [Fact]
    public async Task given_http_404_partition_not_found_when_sending_keyed_should_invalidate_topic_and_retry_once()
    {
        var token = TestContext.Current.CancellationToken;
        var topicReads = 0;
        var posts = 0;
        var handler = new ScriptedHttpHandler((req, _) =>
        {
            if (req.Method == HttpMethod.Get)
            {
                var read = Interlocked.Increment(ref topicReads);
                var count = read == 1 ? 4 : 1;
                var partitions = read == 1
                    ? """[{"id":0,"created_at":0,"segments_count":0,"current_offset":0,"size":0,"messages_count":0,"context":{"incarnation":1,"owner_generation":0,"metadata_op":1}},{"id":1,"created_at":0,"segments_count":0,"current_offset":0,"size":0,"messages_count":0,"context":{"incarnation":2,"owner_generation":0,"metadata_op":1}},{"id":2,"created_at":0,"segments_count":0,"current_offset":0,"size":0,"messages_count":0,"context":{"incarnation":3,"owner_generation":0,"metadata_op":1}},{"id":3,"created_at":0,"segments_count":0,"current_offset":0,"size":0,"messages_count":0,"context":{"incarnation":4,"owner_generation":0,"metadata_op":1}}]"""
                    : """[{"id":0,"created_at":0,"segments_count":0,"current_offset":0,"size":0,"messages_count":0,"context":{"incarnation":10,"owner_generation":0,"metadata_op":2}}]""";
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
                {
                    RequestMessage = req,
                    Content = new StringContent(
                        $$"""{"id":2,"name":"t","created_at":0,"size":0,"messages_count":0,"partitions_count":{{count}},"partitions":{{partitions}}}""",
                        Encoding.UTF8, "application/json")
                });
            }

            if (Interlocked.Increment(ref posts) == 1)
            {
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound)
                {
                    RequestMessage = req,
                    Content = new StringContent(
                        """{"id":3007,"code":"partition_not_found","reason":"partition not found"}""",
                        Encoding.UTF8, "application/json")
                });
            }

            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                RequestMessage = req,
                Content = new StringContent("""{"confirmations":[]}""", Encoding.UTF8, "application/json")
            });
        });

        using var httpClient = new HttpClient(handler) { BaseAddress = new Uri("http://localhost:3000") };
        using var client = new HttpMessageStream(httpClient);

        await client.SendMessagesAsync(Stream, Topic, Partitioning.EntityIdString("k"),
            [new Message(Guid.NewGuid(), "a"u8.ToArray())], token);

        Assert.Equal(2, Volatile.Read(ref topicReads));
        Assert.Equal(2, Volatile.Read(ref posts));
    }

    [Fact]
    public void given_publisher_constructor_when_initial_retry_delay_is_negative_should_throw()
    {
        var client = new Mock<IIggyClient>();
        var config = new IggyPublisherConfig
        {
            StreamId = Stream,
            TopicId = Topic,
            EnableRetry = true,
            InitialRetryDelay = TimeSpan.FromMilliseconds(-1)
        };

        Assert.Throws<InvalidOperationException>(() =>
            new IggyPublisher(client.Object, config, NullLogger<IggyPublisher>.Instance));
    }

    private static byte[] BuildEviction(EvictionReason reason)
    {
        var frame = new byte[HEADER_SIZE];
        BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(SIZE_OFFSET), HEADER_SIZE);
        frame[COMMAND_OFFSET] = COMMAND_EVICTION;
        frame[EVICTION_REASON_OFFSET] = (byte)reason;
        return frame;
    }

    private sealed class ScriptedHttpHandler(
        Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> handle) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
            CancellationToken cancellationToken) => handle(request, cancellationToken);
    }
}
