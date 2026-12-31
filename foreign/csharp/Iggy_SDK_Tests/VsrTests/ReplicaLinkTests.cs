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
using System.Reflection;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Kinds;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using static Apache.Iggy.Tests.VsrTests.MockFrames;

namespace Apache.Iggy.Tests.VsrTests;

/// <summary>
///     The background replica links of the TCP client. Mirrors the slot tests of
///     <c>core/sdk/src/links/replicas.rs</c>.
/// </summary>
public sealed class ReplicaLinkTests
{
    private const int MaxRetries = 1;
    private const int WaitMs = 5_000;
    private const int MeasuredRestarts = 4;
    private const int BindsPerRestart = 2;
    private static readonly TimeSpan Heartbeat = TimeSpan.FromMilliseconds(20);
    private static readonly TimeSpan CadenceHeartbeat = TimeSpan.FromMilliseconds(150);
    private static readonly Identifier Stream = Identifier.Numeric(1);
    private static readonly Identifier Topic = Identifier.Numeric(2);
    private static readonly uint[] Groups = [3, 4];

    [Fact]
    public async Task given_an_outage_longer_than_the_retry_budget_when_the_node_returns_should_resume_on_its_own()
    {
        var token = TestContext.Current.CancellationToken;
        // Nothing listens on the advertised port, so every bind below comes from a dial to the configured endpoint.
        var advertisedPort = UnusedPort();
        var down = false;
        using var node = new MockNode();
        node.Serve(request => Volatile.Read(ref down) ? throw new IOException("outage")
            : request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(advertisedPort) : Answer(request));
        using var client = await SignedInAsync(node.Port);
        var states = RecordStates(client);
        int Binds() => node.Requests(BIND_SESSION_CODE);

        Volatile.Write(ref down, true);
        // The redial after the drop binds once and uses up the budget, so a third bind proves a restart.
        Assert.True(await EventuallyAsync(() => Binds() >= 3),
            $"The heartbeat restarts a link that used up its retry budget. Binds: {Binds()}.");
        Assert.Contains(ConnectionState.Disconnected, states);
        Volatile.Write(ref down, false);

        Assert.True(await EventuallyAsync(() => states.LastOrDefault() == ConnectionState.Authenticated),
            "The client resumes its session without an application call.");
        await client.PingAsync(token);
        Assert.Equal(1, node.Registrations);
    }

    [Fact]
    public async Task given_a_malformed_bind_reply_when_the_node_recovers_should_retry_the_slot()
    {
        using var node = new MockNode();
        var drop = 0;
        var binds = 0;
        node.Serve(request =>
        {
            if (request.Code == PING_CODE && Interlocked.Exchange(ref drop, 0) == 1)
            {
                throw new IOException("lost link");
            }
            if (request.Code == BIND_SESSION_CODE && Interlocked.Increment(ref binds) == 1)
            {
                return Reply(OPERATION_NON_REPLICATED, [0]);
            }
            return request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request);
        });
        using var client = await SignedInAsync(node.Port);
        Volatile.Write(ref drop, 1);

        Assert.True(await EventuallyAsync(() => Volatile.Read(ref binds) >= 2),
            "A malformed bind reply must not leave the replica slot stopped.");
        await client.PingAsync(TestContext.Current.CancellationToken);
        Assert.Equal(1, node.Registrations);
    }

    [Fact]
    public async Task given_one_link_out_of_retries_among_live_ones_when_the_heartbeat_ticks_should_restart_it()
    {
        var token = TestContext.Current.CancellationToken;
        using var cluster = new LinkCluster();
        using var client = await SignedInAsync(cluster.Coordinator.Port);
        int Binds() => cluster.Primary.Requests(BIND_SESSION_CODE);
        Assert.True(await EventuallyAsync(() => Binds() == 1), "The partition primary link binds the session.");

        cluster.PrimaryDown = true;
        // One redial after the drop, then two dials per restart, so a fourth bind proves a restart.
        Assert.True(await EventuallyAsync(() => Binds() >= 4),
            $"The heartbeat restarts a link that used up its retry budget. Binds: {Binds()}.");
        cluster.PrimaryDown = false;
        await client.StoreOffsetAsync(Consumer.New(3), Stream, Topic, 10, 0, token);

        Assert.Equal(1, Volatile.Read(ref cluster.PrimaryWrites));
        Assert.Equal(1, cluster.Coordinator.Registrations);
        Assert.Equal(0, cluster.Primary.Registrations);
    }

    [Fact]
    public async Task given_a_disconnected_member_of_two_groups_when_the_heartbeat_ticks_should_restart_links_without_syncing_groups()
    {
        using var cluster = new LinkCluster();
        var logger = new Mock<ILogger>();
        var loggers = new Mock<ILoggerFactory>();
        loggers.Setup(factory => factory.CreateLogger(It.IsAny<string>())).Returns(logger.Object);
        using var client = await InGroupsAsync(cluster, loggers.Object);
        var states = RecordStates(client);
        int Binds() => cluster.Primary.Requests(BIND_SESSION_CODE);
        // A failed group sync is the only warning a client without a ready link logs.
        int Warnings() => logger.Invocations.Count(call => call.Method.Name == nameof(ILogger.Log)
            && call.Arguments[0] is LogLevel.Warning);
        cluster.PrimaryDown = true;
        Assert.True(await EventuallyAsync(() => Binds() >= 2), "The partition primary link uses up its retry budget.");

        cluster.Coordinator.Kill();
        Assert.True(await EventuallyAsync(() => states.Contains(ConnectionState.Disconnected)),
            "The metadata primary link uses up its retry budget too.");
        var binds = Binds();
        // The tick that restarts the link begins after every group sync of an earlier tick has ended.
        Assert.True(await EventuallyAsync(() => Binds() > binds),
            $"Group syncs with no link to reach must not hold up link restarts. Binds: {Binds()}.");
        var warnings = Warnings();
        binds = Binds();

        // Two dials per restart, so eight more binds prove four more restarts.
        Assert.True(await EventuallyAsync(() => Binds() >= binds + 8),
            $"The heartbeat keeps restarting links while disconnected. Binds: {Binds()}.");
        Assert.Equal(warnings, Warnings());
    }

    [Fact]
    public async Task given_a_coordinator_holding_group_syncs_when_the_heartbeat_ticks_should_keep_restarting_links()
    {
        using var cluster = new LinkCluster();
        using var client = await InGroupsAsync(cluster);
        int Binds() => cluster.Primary.Requests(BIND_SESSION_CODE);
        cluster.PrimaryDown = true;
        Assert.True(await EventuallyAsync(() => Binds() >= 2), "The partition primary link uses up its retry budget.");

        cluster.SyncsHeld = true;
        var binds = Binds();

        // Two dials per restart, so eight more binds prove four restarts.
        Assert.True(await EventuallyAsync(() => Binds() >= binds + 8),
            $"Group syncs the coordinator never answers must not hold up link restarts. Binds: {Binds()}.");
    }

    [Fact]
    public async Task given_a_coordinator_holding_the_syncs_of_three_groups_when_the_heartbeat_ticks_should_restart_links_every_tick()
    {
        using var cluster = new LinkCluster();
        var failures = 0;
        var logger = new Mock<ILogger>();
        logger.Setup(log => log.IsEnabled(It.IsAny<LogLevel>())).Returns(true);
        logger.Setup(log => log.Log(It.IsAny<LogLevel>(), It.IsAny<EventId>(),
                It.IsAny<It.IsAnyType>(), It.IsAny<Exception?>(), It.IsAny<Func<It.IsAnyType, Exception?, string>>()))
            .Callback(new InvocationAction(call =>
            {
                if (call.Arguments[2]?.ToString()?.StartsWith("Failed to refresh the consumer group assignment", StringComparison.Ordinal) == true)
                {
                    Interlocked.Increment(ref failures);
                }
            }));
        var loggers = new Mock<ILoggerFactory>();
        loggers.Setup(factory => factory.CreateLogger(It.IsAny<string>())).Returns(logger.Object);
        using var client = await InGroupsAsync(cluster, loggers.Object, groups: [3, 4, 5], heartbeat: CadenceHeartbeat);
        int Binds() => cluster.Primary.Requests(BIND_SESSION_CODE);
        cluster.PrimaryDown = true;
        Assert.True(await EventuallyAsync(() => Binds() >= 2), "The partition primary link uses up its retry budget.");
        cluster.SyncsHeld = true;
        var observations = new ConcurrentQueue<int>();
        cluster.OnPrimaryBind = () => observations.Enqueue(Volatile.Read(ref failures));
        Assert.True(await EventuallyAsync(() => observations.Count >= BindsPerRestart * (MeasuredRestarts + 1)),
            $"Binds: {Binds()}.");
        var restarts = observations.ToArray().Where((_, index) => index % BindsPerRestart == 0).ToArray();
        for (var index = 1; index < restarts.Length; index++)
        {
            Assert.InRange(restarts[index] - restarts[index - 1], 0, 1);
        }
        Assert.True(restarts[^1] > restarts[0], "At least one held sync exhausted the shared refresh budget.");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task given_a_transient_bind_refusal_when_reading_metadata_should_retry_on_the_same_connection(
        bool reconnect)
    {
        using var cluster = new LinkCluster(refuseFirstCoordinatorBind: true);
        using var client = await SignedInAsync(cluster.Primary.Port, reconnect);

        var metadata = await client.GetClusterMetadataAsync(TestContext.Current.CancellationToken);

        Assert.NotNull(metadata);
        Assert.Equal(1, cluster.Coordinator.Connections);
        Assert.Equal(2, cluster.Coordinator.Requests(BIND_SESSION_CODE));
        Assert.Equal(1, cluster.Coordinator.Requests(GET_CLUSTER_METADATA_CODE));
        Assert.Equal(0, cluster.Coordinator.Registrations);
    }

    [Fact]
    public async Task given_reconnection_disabled_when_a_link_drops_should_keep_it_down()
    {
        using var cluster = new LinkCluster();
        using var client = await SignedInAsync(cluster.Coordinator.Port, reconnect: false);
        Assert.True(await EventuallyAsync(() => cluster.Primary.Requests(BIND_SESSION_CODE) == 1),
            "The partition primary link binds the session.");

        cluster.PrimaryDown = true;
        Assert.True(await EventuallyAsync(() => cluster.Primary.ActiveConnections == 0),
            "The partition primary link drops.");
        cluster.PrimaryDown = false;
        var pings = cluster.Coordinator.Pings;
        Assert.True(await EventuallyAsync(() => cluster.Coordinator.Pings >= pings + 3),
            "The heartbeat keeps running on the live link.");

        Assert.Equal(1, cluster.Primary.Connections);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task given_a_link_out_of_retries_when_the_client_logs_out_or_is_disposed_should_never_redial_it(
        bool logout)
    {
        var token = TestContext.Current.CancellationToken;
        using var cluster = new LinkCluster();
        using var client = await SignedInAsync(cluster.Coordinator.Port);
        cluster.PrimaryDown = true;
        Assert.True(await EventuallyAsync(() => cluster.Primary.Requests(BIND_SESSION_CODE) >= 2),
            "The partition primary link uses up its retry budget.");
        // Refused from here on, so only a dial after the sign-out can reach the replacement.
        cluster.Primary.Kill();

        if (logout)
        {
            await client.LogoutUserAsync(token);
        }
        else
        {
            client.Dispose();
        }
        using var replacement = cluster.ReplacePrimary();
        await Task.Delay(Heartbeat * 10, token);

        Assert.Equal(0, replacement.Connections);
    }

    [Fact]
    public async Task given_a_single_node_advertising_another_address_when_its_link_drops_should_redial_the_configured_endpoint()
    {
        var token = TestContext.Current.CancellationToken;
        // A port mapping in front of the node, which advertises a port that nothing listens on.
        var advertisedPort = UnusedPort();
        var drop = 0;
        using var node = new MockNode();
        node.Serve(request => request.Code == CommandCodes.GET_STATS_CODE && Interlocked.Exchange(ref drop, 0) == 1
            ? throw new IOException("drop")
            : request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(advertisedPort) : Answer(request));
        using var client = await SignedInAsync(node.Port);
        var configured = $"127.0.0.1:{node.Port}";

        Assert.Equal(configured, client.GetCurrentAddress());
        await client.GetStatsAsync(token);
        Assert.Equal(1, node.Connections);

        Volatile.Write(ref drop, 1);
        await client.GetStatsAsync(token);

        Assert.Equal(2, node.Connections);
        Assert.Equal(1, node.Requests(BIND_SESSION_CODE));
        Assert.Equal(1, node.Registrations);
        Assert.Equal(configured, client.GetCurrentAddress());
    }

    [Fact]
    public async Task given_a_single_node_when_a_reconnect_reaches_it_through_its_advertised_address_should_adopt_that_link()
    {
        var token = TestContext.Current.CancellationToken;
        using var advertised = new MockNode();
        using var configured = new MockNode();
        byte[] Handle(MockRequest request) => request.Code == GET_CLUSTER_METADATA_CODE
            ? StandaloneRoster(advertised.Port) : Answer(request);
        advertised.Serve(Handle);
        configured.Serve(Handle);
        using var client = await SignedInAsync(configured.Port);
        var states = RecordStates(client);

        // The configured endpoint stays down, so the reconnect falls back to the advertised address.
        configured.Kill();
        Assert.True(await EventuallyAsync(() => states.Contains(ConnectionState.Disconnected)),
            "The client loses its link to the configured endpoint.");
        await client.ConnectAsync(token);
        await client.GetStatsAsync(token);

        Assert.Equal(1, advertised.Connections);
    }

    [Fact]
    public async Task given_a_single_node_when_the_base_address_changes_after_connect_should_keep_the_configured_endpoint()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        using var moved = new MockNode();
        node.Serve(request => request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request));
        moved.Serve(Answer);
        var configuration = Configuration(node.Port);
        var configured = configuration.BaseAddress;
        using var client = await SignedInAsync(configuration);

        configuration.BaseAddress = $"127.0.0.1:{moved.Port}";
        await client.GetClusterMetadataAsync(token);
        await client.GetStatsAsync(token);

        Assert.Equal(configured, client.GetCurrentAddress());
        Assert.Equal(1, node.Connections);
        Assert.Equal(0, moved.Connections);
    }

    [Fact]
    public async Task given_a_connection_event_handler_taking_an_application_lock_when_disposed_under_that_lock_should_not_deadlock()
    {
        var token = TestContext.Current.CancellationToken;
        using var cluster = new LinkCluster();
        using var client = new TcpMessageStream(Configuration(cluster.Coordinator.Port, heartbeat: TimeSpan.FromHours(1)),
            NullLoggerFactory.Instance);
        await client.ConnectAsync(token);

        var appLock = new object();
        var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var disposeHoldingLock = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handlerCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        client.SubscribeConnectionEvents(change =>
        {
            if (change.CurrentState == ConnectionState.Authenticated)
            {
                handlerEntered.TrySetResult();
                disposeHoldingLock.Task.Wait(TimeSpan.FromSeconds(5));
                lock (appLock)
                {
                    handlerCompleted.TrySetResult();
                }
            }
            return Task.CompletedTask;
        });

        var loginTask = client.LoginUserAsync("iggy", "iggy", token);
        await handlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        var disposeTask = Task.Run(() =>
        {
            lock (appLock)
            {
                disposeHoldingLock.TrySetResult();
                client.Dispose();
            }
        }, token);

        await Task.WhenAll(loginTask, disposeTask, handlerCompleted.Task).WaitAsync(TimeSpan.FromSeconds(5), token);
    }

    [Fact]
    public async Task given_a_blocked_connection_logger_when_connecting_should_finish_before_the_logger_returns()
    {
        var token = TestContext.Current.CancellationToken;
        using var cluster = new LinkCluster();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var loggerFactory = new CallbackLoggerFactory(message =>
        {
            if (message.Contains("Connecting -> Connected", StringComparison.Ordinal))
            {
                entered.TrySetResult();
                release.Task.Wait(TimeSpan.FromSeconds(10), token);
            }
        });
        using var client = new TcpMessageStream(Configuration(cluster.Coordinator.Port), loggerFactory);
        var connect = Task.Run(() => client.ConnectAsync(token), token);
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
            await connect.WaitAsync(TimeSpan.FromSeconds(2), token);
        }
        finally
        {
            release.TrySetResult();
            await connect.WaitAsync(TimeSpan.FromSeconds(5), token);
        }
    }

    [Fact]
    public async Task given_two_overlapping_connection_state_changes_when_first_logs_slowly_should_report_current_state_last()
    {
        var token = TestContext.Current.CancellationToken;
        using var coordinator = new MockNode();
        using var primary = new MockNode();
        var pauseDisconnectedLog = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseDisconnectedLog = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var interceptDisconnected = 0;

        var holdConnectRoster = 0;
        var parkedConnectRoster = new TaskCompletionSource<MockRequest>(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdPrimaryBind = 0;
        var primaryBindReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePrimaryBind = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dropOnce = 0;

        byte[] Roster()
        {
            var body = new List<byte>();
            WriteString(body, "links");
            body.AddRange(BitConverter.GetBytes(2u));
            WriteNode(body, coordinator.Port, true, 0);
            WriteNode(body, primary.Port, false, 1);
            return Reply(OPERATION_NON_REPLICATED, body.ToArray());
        }

        coordinator.Serve(request =>
        {
            if (Volatile.Read(ref dropOnce) == 1)
            {
                throw new IOException("outage");
            }
            if (request.Code == GET_CLUSTER_METADATA_CODE
                && Interlocked.Exchange(ref holdConnectRoster, 0) == 1)
            {
                parkedConnectRoster.TrySetResult(request);
                return null;
            }
            return request.Code == GET_CLUSTER_METADATA_CODE ? Roster() : Answer(request);
        });
        primary.Serve(request =>
        {
            if (Volatile.Read(ref dropOnce) == 1)
            {
                throw new IOException("outage");
            }
            if (request.Code == BIND_SESSION_CODE && Interlocked.Exchange(ref holdPrimaryBind, 0) == 1)
            {
                primaryBindReached.TrySetResult();
                releasePrimaryBind.Task.Wait(TimeSpan.FromSeconds(5));
            }
            return request.Code == GET_CLUSTER_METADATA_CODE ? Roster() : Answer(request);
        });

        using var loggerFactory = new CallbackLoggerFactory(message =>
        {
            if (message.Contains("Authenticated -> Disconnected", StringComparison.Ordinal)
                && Interlocked.Exchange(ref interceptDisconnected, 0) == 1)
            {
                pauseDisconnectedLog.TrySetResult();
                releaseDisconnectedLog.Task.Wait(TimeSpan.FromSeconds(5));
            }
        });

        using var client = await SignedInAsync(
            Configuration(coordinator.Port, reconnect: false, heartbeat: TimeSpan.FromHours(1)),
            loggerFactory);
        var states = RecordStates(client);
        Assert.True(await EventuallyAsync(() => primary.Requests(BIND_SESSION_CODE) == 1));

        // Drop both links so ReadyReplicaLinks is empty while the session stays bound.
        Volatile.Write(ref dropOnce, 1);
        await Assert.ThrowsAnyAsync<Exception>(() => client.SendBinaryRequestToReplicaAsync(CommandCodes.GET_STATS_CODE, [], 0, token));
        await Assert.ThrowsAnyAsync<Exception>(() => client.SendBinaryRequestToReplicaAsync(CommandCodes.GET_STATS_CODE, [], 1, token));
        Assert.True(await EventuallyAsync(() => states.Contains(ConnectionState.Disconnected)));
        Volatile.Write(ref dropOnce, 0);

        // Start ConnectAsync: it resumes the session on coordinator and parks on its roster read.
        Volatile.Write(ref holdConnectRoster, 1);
        Volatile.Write(ref holdPrimaryBind, 1);
        var reconnectTask = client.ConnectAsync(token);
        var parkedRequest = await parkedConnectRoster.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        // A concurrent GetClusterMetadataAsync installs replica links and starts binding primary.
        await client.GetClusterMetadataAsync(token);
        await primaryBindReached.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        // Fail ConnectAsync's roster read so it enters SetConnectionState(Disconnected) and pauses in the logger.
        Volatile.Write(ref interceptDisconnected, 1);
        await coordinator.AnswerParkedAsync(parkedRequest,
            Reply(parkedRequest.Operation, [], VsrError.INVALID_COMMAND));
        await pauseDisconnectedLog.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        // While Disconnected is paused in its logger, let primary finish binding and transition to Authenticated.
        releasePrimaryBind.TrySetResult();
        Assert.True(await EventuallyAsync(() => client.State == ConnectionState.Authenticated));
        releaseDisconnectedLog.TrySetResult();

        await Assert.ThrowsAnyAsync<Exception>(() => reconnectTask.WaitAsync(TimeSpan.FromSeconds(5), token));
        await client.SendBinaryRequestToReplicaAsync(CommandCodes.GET_STATS_CODE, [], 1, token);
        Assert.Equal(ConnectionState.Authenticated, client.State);
        Assert.True(await EventuallyAsync(() => states.LastOrDefault() == ConnectionState.Authenticated),
            $"Expected last reported state to be Authenticated while client is healthy, saw [{string.Join(", ", states)}].");
    }

    [Fact]
    public async Task given_a_disconnected_client_when_a_roster_reply_is_handled_should_not_open_new_replica_connections()
    {
        var token = TestContext.Current.CancellationToken;
        using var cluster = new LinkCluster();
        using var client = await SignedInAsync(
            Configuration(cluster.Coordinator.Port, heartbeat: TimeSpan.FromHours(1)));
        Assert.True(await EventuallyAsync(() => cluster.Primary.Requests(BIND_SESSION_CODE) == 1));

        var continuations = new NativeRecoveryTests.HeldContinuations();
        var metadataTask = continuations.Run(() => client.GetClusterMetadataAsync(token));
        await continuations.Posted.WaitAsync(TimeSpan.FromSeconds(5), token);

        await client.DisconnectAsync();
        var coordinatorConnections = cluster.Coordinator.Connections;
        var primaryConnections = cluster.Primary.Connections;

        await continuations.FinishAsync(metadataTask, token);
        Assert.Equal(ConnectionState.Disconnected, client.State);

        Assert.Equal(coordinatorConnections, cluster.Coordinator.Connections);
        Assert.Equal(primaryConnections, cluster.Primary.Connections);
    }

    [Fact]
    public async Task given_a_newer_four_node_roster_when_an_older_three_node_roster_arrives_should_keep_fourth_node_open()
    {
        var token = TestContext.Current.CancellationToken;
        using var node0 = new MockNode();
        using var node1 = new MockNode();
        using var node2 = new MockNode();
        using var node3 = new MockNode();

        byte[] BuildRoster(ulong commit, MockNode[] nodes)
        {
            var body = new List<byte>();
            WriteString(body, "four");
            body.AddRange(BitConverter.GetBytes((uint)nodes.Length));
            for (byte i = 0; i < nodes.Length; i++)
            {
                WriteNode(body, nodes[i].Port, i == 0, i);
            }
            var reply = Reply(OPERATION_NON_REPLICATED, body.ToArray());
            BinaryPrimitives.WriteUInt64LittleEndian(reply.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET), commit);
            return reply;
        }

        var serveStale = 0;
        byte[] ServeNode(MockRequest request)
        {
            if (request.Code == GET_CLUSTER_METADATA_CODE)
            {
                return Volatile.Read(ref serveStale) == 1
                    ? BuildRoster(5, [node0, node1, node2])
                    : BuildRoster(10, [node0, node1, node2, node3]);
            }
            return Answer(request);
        }

        node0.Serve(ServeNode);
        node1.Serve(ServeNode);
        node2.Serve(ServeNode);
        node3.Serve(ServeNode);

        using var client = await SignedInAsync(Configuration(node0.Port, heartbeat: TimeSpan.FromHours(1)));
        Assert.True(await EventuallyAsync(() => node3.Requests(BIND_SESSION_CODE) == 1 && node3.ActiveConnections == 1));

        Volatile.Write(ref serveStale, 1);
        await client.GetClusterMetadataAsync(token);

        Assert.Equal(1, node3.ActiveConnections);
        await client.SendBinaryRequestToReplicaAsync(CommandCodes.GET_STATS_CODE, [], 3, token);
    }

    [Fact]
    public async Task given_recovery_between_bursts_when_connect_succeeds_should_release_waiting_calls()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        node.Serve(request => request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request));
        var retry = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var loggerFactory = new CallbackLoggerFactory(message =>
        {
            if (message.Contains("recovery will retry", StringComparison.Ordinal))
            {
                retry.TrySetResult();
            }
        });
        using var client = await SignedInAsync(Configuration(node.Port, heartbeat: TimeSpan.FromMinutes(1)),
            loggerFactory);
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;
        node.Kill();
        var recover = typeof(TcpMessageStream).GetMethod("ScheduleSessionRecovery",
            BindingFlags.Instance | BindingFlags.NonPublic)!;
        recover.Invoke(client, [generation]);
        await retry.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(TimeSpan.FromSeconds(3));
        var pending = client.GetClusterMetadataAsync(deadline.Token);
        using var replacement = new MockNode(node.Port);
        replacement.Serve(request => request.Code == GET_CLUSTER_METADATA_CODE
            ? StandaloneRoster(replacement.Port) : Answer(request));
        await client.ConnectAsync(deadline.Token);
        Assert.NotNull(await pending);
    }

    [Fact]
    public async Task given_a_reconnect_when_the_roster_is_older_should_restore_links_from_the_last_accepted_roster()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        var attempts = 0;
        var drop = false;
        node.Serve(request =>
        {
            if (Volatile.Read(ref drop))
            {
                throw new IOException("outage");
            }
            if (request.Code != GET_CLUSTER_METADATA_CODE)
            {
                return Answer(request);
            }
            var reply = StandaloneRoster(node.Port);
            BinaryPrimitives.WriteUInt64LittleEndian(reply.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET),
                Interlocked.Increment(ref attempts) == 1 ? 20ul : 10ul);
            return reply;
        });
        using var client = await SignedInAsync(
            Configuration(node.Port, reconnect: false, heartbeat: TimeSpan.FromHours(1)));
        Volatile.Write(ref drop, true);
        await Assert.ThrowsAnyAsync<Exception>(() => client.PingAsync(token));
        Assert.True(await EventuallyAsync(() => client.State == ConnectionState.Disconnected));
        Volatile.Write(ref drop, false);
        await client.ConnectAsync(token);
        await client.SendBinaryRequestToReplicaAsync(CommandCodes.GET_STATS_CODE, [], 0, token)
            .WaitAsync(TimeSpan.FromSeconds(3), token);
        Assert.Equal(1, node.Requests(CommandCodes.GET_STATS_CODE));
    }

    [Fact]
    public async Task given_unlimited_retries_when_all_replica_links_drop_should_report_disconnected()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        var down = false;
        node.Serve(request => Volatile.Read(ref down) ? throw new IOException("outage")
            : request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request));

        var config = new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp,
            HeartbeatInterval = TimeSpan.FromMilliseconds(20),
            ReconnectionSettings = new ReconnectionSettings
            {
                Enabled = true,
                MaxRetries = 0,
                InitialDelay = TimeSpan.FromMilliseconds(20),
                MaxDelay = TimeSpan.FromMilliseconds(20),
                WaitAfterReconnect = TimeSpan.Zero
            }
        };
        using var client = await SignedInAsync(config);
        var states = RecordStates(client);

        Volatile.Write(ref down, true);
        Assert.True(await EventuallyAsync(() => client.State == ConnectionState.Disconnected
            && states.Contains(ConnectionState.Disconnected)),
            $"Expected Disconnected when all links drop with MaxRetries = 0, state={client.State}.");
    }

    [Fact]
    public async Task given_a_reconnecting_client_with_held_bind_when_an_old_link_finishes_should_not_report_authenticated_early()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        var dropOnce = 0;
        var holdBind = 0;
        var bindParked = new TaskCompletionSource<MockRequest>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Serve(request =>
        {
            if (Volatile.Read(ref dropOnce) == 1)
            {
                throw new IOException("drop");
            }
            if (request.Code == BIND_SESSION_CODE && Interlocked.Exchange(ref holdBind, 0) == 1)
            {
                bindParked.TrySetResult(request);
                return null;
            }
            return request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request);
        });

        using var client = await SignedInAsync(
            Configuration(node.Port, reconnect: false, heartbeat: TimeSpan.FromHours(1)));
        var states = RecordStates(client);

        Volatile.Write(ref dropOnce, 1);
        await Assert.ThrowsAnyAsync<Exception>(() => client.PingAsync(token));
        Assert.True(await EventuallyAsync(() => client.State == ConnectionState.Disconnected));
        Volatile.Write(ref dropOnce, 0);

        // Clear recorded states before reconnecting.
        while (states.TryDequeue(out _)) { }

        Volatile.Write(ref holdBind, 1);
        var connectTask = client.ConnectAsync(token);
        var parkedBind = await bindParked.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        // Simulate a stopping replica link calling NotifyReplicaChange while ResumeSessionAsync is awaiting BIND_SESSION.
        var notify = typeof(TcpMessageStream).GetMethod("NotifyReplicaChange",
            BindingFlags.Instance | BindingFlags.NonPublic)!;
        var gate = typeof(TcpMessageStream).GetField("_pollRoutingGate",
            BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;
        lock (gate)
        {
            notify.Invoke(client, null);
        }

        await client.DrainConnectionEventsAsync(token);
        Assert.NotEqual(ConnectionState.Authenticated, client.State);
        Assert.DoesNotContain(ConnectionState.Authenticated, states);

        await node.AnswerParkedAsync(parkedBind, Answer(parkedBind));
        await connectTask.WaitAsync(TimeSpan.FromSeconds(5), token);
        Assert.Equal(ConnectionState.Authenticated, client.State);
    }

    [Fact]
    public async Task given_a_silent_node_when_heartbeat_times_out_should_close_link_and_route_writes_to_healthy_node()
    {
        var token = TestContext.Current.CancellationToken;
        using var healthy = new MockNode();
        using var silent = new MockNode();
        var blackhole = 0;
        var primaryReplica = (byte)1;
        var healthyWrites = 0;

        byte[] Roster()
        {
            var body = new List<byte>();
            WriteString(body, "silent");
            body.AddRange(BitConverter.GetBytes(2u));
            WriteNode(body, healthy.Port, true, 0);
            WriteNode(body, silent.Port, false, 1);
            return Reply(OPERATION_NON_REPLICATED, body.ToArray());
        }

        healthy.Serve(request =>
        {
            if (request.Code == GET_CLUSTER_METADATA_CODE)
            {
                return Roster();
            }
            if (request.Code == CommandCodes.GET_PARTITION_ROUTE_CODE)
            {
                var primary = Volatile.Read(ref primaryReplica);
                return RouteReply(request, new PartitionContext(17, 0, 2), primary, view: primary == 0 ? 1u : 0u);
            }
            if (request.Operation == (byte)VsrOperation.StoreConsumerOffset)
            {
                Interlocked.Increment(ref healthyWrites);
            }
            return Answer(request);
        });
        silent.Serve(request =>
        {
            if (Volatile.Read(ref blackhole) == 1)
            {
                return null;
            }
            if (request.Code == GET_CLUSTER_METADATA_CODE)
            {
                return Roster();
            }
            if (request.Code == CommandCodes.GET_PARTITION_ROUTE_CODE)
            {
                return RouteReply(request, new PartitionContext(17, 0, 1), 1);
            }
            return Answer(request);
        });

        using var client = await SignedInAsync(
            Configuration(healthy.Port, reconnect: true, heartbeat: TimeSpan.FromMilliseconds(100)));
        Assert.True(await EventuallyAsync(() => silent.Requests(BIND_SESSION_CODE) == 1 && silent.ActiveConnections == 1));
        await client.StoreOffsetAsync(Consumer.New(3), Stream, Topic, 1, 0, token);

        Volatile.Write(ref primaryReplica, 0);
        Volatile.Write(ref blackhole, 1);

        Assert.True(await EventuallyAsync(() => silent.Connections >= 2),
            "Silent replica link must be closed after its heartbeat times out.");

        await client.StoreOffsetAsync(Consumer.New(3), Stream, Topic, 2, 0, token);
        Assert.Equal(1, Volatile.Read(ref healthyWrites));
    }

    [Fact]
    public async Task given_two_concurrent_rosters_when_remembered_should_keep_endpoints_and_links_matching()
    {
        var token = TestContext.Current.CancellationToken;
        using var node0 = new MockNode();
        using var node1 = new MockNode();
        using var node2 = new MockNode();
        using var node3 = new MockNode();

        ClusterMetadata BuildMetadata(MockNode[] nodes) => new()
        {
            Name = "concurrent",
            Nodes = nodes.Select((n, idx) => new ClusterNode
            {
                Name = $"node-{idx}",
                Ip = "127.0.0.1",
                ReplicaId = (byte)idx,
                Endpoints = new TransportEndpoints { Tcp = n.Port, Quic = 0, Http = 0, WebSocket = 0 },
                Role = idx == 0 ? ClusterNodeRole.Leader : ClusterNodeRole.Follower,
                Status = ClusterNodeStatus.Healthy
            }).ToArray()
        };

        byte[] Roster4()
        {
            var body = new List<byte>();
            WriteString(body, "concurrent");
            body.AddRange(BitConverter.GetBytes(4u));
            WriteNode(body, node0.Port, true, 0);
            WriteNode(body, node1.Port, false, 1);
            WriteNode(body, node2.Port, false, 2);
            WriteNode(body, node3.Port, false, 3);
            return Reply(OPERATION_NON_REPLICATED, body.ToArray());
        }

        byte[] Serve(MockRequest r) => r.Code == GET_CLUSTER_METADATA_CODE ? Roster4() : Answer(r);
        node0.Serve(Serve);
        node1.Serve(Serve);
        node2.Serve(Serve);
        node3.Serve(Serve);

        using var client = await SignedInAsync(Configuration(node0.Port, heartbeat: TimeSpan.FromHours(1)));
        Assert.True(await EventuallyAsync(() => node3.Requests(BIND_SESSION_CODE) == 1));

        var endpointsField = typeof(TcpMessageStream).GetField("_replicaEndpoints",
            BindingFlags.Instance | BindingFlags.NonPublic)!;
        var linksField = typeof(TcpMessageStream).GetField("_replicaLinks",
            BindingFlags.Instance | BindingFlags.NonPublic)!;
        var gate = typeof(TcpMessageStream).GetField("_pollRoutingGate",
            BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;
        var remember = typeof(TcpMessageStream).GetMethod("RememberRoster",
            BindingFlags.Instance | BindingFlags.NonPublic)!;

        var four = BuildMetadata([node0, node1, node2, node3]);
        var three = BuildMetadata([node0, node1, node2]);
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;

        // Stress concurrent roster installations and verify endpoints and links never diverge.
        var invoke = (ClusterMetadata meta) =>
        {
            var parameters = remember.GetParameters();
            if (parameters.Length == 1)
            {
                remember.Invoke(client, [meta]);
            }
            else if (parameters.Length == 4)
            {
                remember.Invoke(client, [meta, 0UL, generation, UInt128.Zero]);
            }
            else
            {
                remember.Invoke(client, [meta, 0UL, generation]);
            }
        };

        var tasks = new List<Task>();
        for (var i = 0; i < 4; i++)
        {
            var useThree = (i & 1) == 0;
            tasks.Add(Task.Run(() =>
            {
                for (var iter = 0; iter < 50; iter++)
                {
                    invoke(useThree ? three : four);
                }
            }, token));
        }

        await Task.WhenAll(tasks);

        lock (gate)
        {
            var endpointKeys = ((Dictionary<byte, string>)endpointsField.GetValue(client)!).Keys.Order().ToArray();
            var linkKeys = ((System.Collections.IDictionary)linksField.GetValue(client)!).Keys.Cast<byte>().Order().ToArray();
            Assert.Equal(endpointKeys, linkKeys);
        }
    }

    private sealed class CallbackLoggerFactory(Action<string> onLog) : ILoggerFactory
    {
        public void AddProvider(ILoggerProvider provider) { }
        public ILogger CreateLogger(string categoryName) => new CallbackLogger(onLog);
        public void Dispose() { }

        private sealed class CallbackLogger(Action<string> onLog) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                Func<TState, Exception?, string> formatter) => onLog(formatter(state, exception));
        }
    }

    private static Task<TcpMessageStream> SignedInAsync(ushort port, bool reconnect = true)
    {
        return SignedInAsync(Configuration(port, reconnect));
    }

    private static async Task<TcpMessageStream> SignedInAsync(IggyClientConfigurator configuration,
        ILoggerFactory? loggers = null)
    {
        var client = new TcpMessageStream(configuration, loggers ?? NullLoggerFactory.Instance);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await client.LoginUserAsync("iggy", "iggy", TestContext.Current.CancellationToken);
        return client;
    }

    /// <summary>
    ///     A signed-in client that a group poll made a member of every group in <paramref name="groups" />, by
    ///     default <see cref="Groups" />.
    /// </summary>
    private static async Task<TcpMessageStream> InGroupsAsync(LinkCluster cluster, ILoggerFactory? loggers = null,
        uint[]? groups = null, TimeSpan? heartbeat = null)
    {
        var client = await SignedInAsync(Configuration(cluster.Coordinator.Port, heartbeat: heartbeat), loggers);
        foreach (var group in groups ?? Groups)
        {
            await client.PollMessagesAsync(Stream, Topic, null, Consumer.Group(group), PollingStrategy.Next(), 1,
                false, TestContext.Current.CancellationToken);
        }
        return client;
    }

    private static IggyClientConfigurator Configuration(ushort port, bool reconnect = true,
        TimeSpan? heartbeat = null) => new()
        {
            BaseAddress = $"127.0.0.1:{port}",
            Protocol = Protocol.Tcp,
            HeartbeatInterval = heartbeat ?? Heartbeat,
            ReconnectionSettings = new ReconnectionSettings
            {
                Enabled = reconnect,
                MaxRetries = MaxRetries,
                InitialDelay = TimeSpan.FromMilliseconds(1),
                MaxDelay = TimeSpan.FromMilliseconds(1),
                WaitAfterReconnect = TimeSpan.Zero
            }
        };

    private static ConcurrentQueue<ConnectionState> RecordStates(TcpMessageStream client)
    {
        var states = new ConcurrentQueue<ConnectionState>();
        client.SubscribeConnectionEvents(change =>
        {
            states.Enqueue(change.CurrentState);
            return Task.CompletedTask;
        });
        return states;
    }

    private static ushort UnusedPort()
    {
        using var probe = new MockNode();
        return probe.Port;
    }

    private static async Task<bool> EventuallyAsync(Func<bool> condition)
    {
        var deadline = Environment.TickCount64 + WaitMs;
        while (!condition())
        {
            if (Environment.TickCount64 >= deadline)
            {
                return false;
            }
            await Task.Delay(5, TestContext.Current.CancellationToken);
        }
        return true;
    }

    /// <summary>
    ///     A metadata primary that stays up and a partition primary whose handler throws while it is down, so the
    ///     node closes every connection on its first request. While syncs are held, the metadata primary answers
    ///     no group sync, and nothing after one on the same connection, until the cluster is disposed.
    /// </summary>
    private sealed class LinkCluster : IDisposable
    {
        internal readonly MockNode Coordinator = new();
        internal readonly MockNode Primary = new();
        private readonly TaskCompletionSource _syncRelease = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal volatile bool PrimaryDown;
        internal volatile bool SyncsHeld;
        internal int PrimaryWrites;
        internal Action? OnPrimaryBind;

        internal LinkCluster(bool refuseFirstCoordinatorBind = false)
        {
            Coordinator.Serve(request =>
            {
                if (refuseFirstCoordinatorBind && request.Code == BIND_SESSION_CODE
                    && Coordinator.Requests(BIND_SESSION_CODE) == 1)
                {
                    return Reply(request.Operation, [], TRANSIENT_NOT_ACCEPTED);
                }
                if (SyncsHeld && request.Code == CommandCodes.SYNC_CONSUMER_GROUP_CODE)
                {
                    _syncRelease.Task.GetAwaiter().GetResult();
                }
                return Handle(request);
            });
            Primary.Serve(request =>
            {
                if (request.Code == BIND_SESSION_CODE)
                {
                    OnPrimaryBind?.Invoke();
                }
                if (PrimaryDown)
                {
                    throw new IOException("outage");
                }
                if (request.Operation == (byte)VsrOperation.StoreConsumerOffset)
                {
                    Interlocked.Increment(ref PrimaryWrites);
                }
                return Handle(request);
            });
        }

        internal MockNode ReplacePrimary()
        {
            var replacement = new MockNode(Primary.Port);
            replacement.Serve(Handle);
            return replacement;
        }

        public void Dispose()
        {
            _syncRelease.TrySetResult();
            Coordinator.Dispose();
            Primary.Dispose();
        }

        private byte[] Handle(MockRequest request)
        {
            if (request.Code == GET_CLUSTER_METADATA_CODE)
            {
                var body = new List<byte>();
                WriteString(body, "links");
                body.AddRange(BitConverter.GetBytes(2u));
                WriteNode(body, Coordinator.Port, true, 0);
                WriteNode(body, Primary.Port, false, 1);
                return Reply(OPERATION_NON_REPLICATED, body.ToArray());
            }
            if (request.Code == CommandCodes.SYNC_CONSUMER_GROUP_CODE)
            {
                // A member that owns no partition yet, so a group poll joins without polling a partition.
                return Reply(OPERATION_NON_REPLICATED, AssignmentBody(1, []));
            }
            return request.Code == CommandCodes.GET_PARTITION_ROUTE_CODE
                ? RouteReply(request, new PartitionContext(17, 0, 1), 1)
                : Answer(request);
        }
    }
}
