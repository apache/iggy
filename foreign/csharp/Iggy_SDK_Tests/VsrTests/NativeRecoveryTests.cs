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
using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Kinds;
using Apache.Iggy.Tests.Utils;
using Apache.Iggy.Utils;
using Apache.Iggy.Messages;
using Partitioning = Apache.Iggy.Kinds.Partitioning;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging.Abstractions;
using static Apache.Iggy.Tests.VsrTests.MockFrames;

namespace Apache.Iggy.Tests.VsrTests;

public sealed partial class NativeRecoveryTests
{
    private const int ZeroCommittedOperation = -1;
    private static readonly Identifier Stream = Identifier.Numeric(1);
    private static readonly Identifier Topic = Identifier.Numeric(2);

    [Fact]
    public async Task given_an_uncertain_write_when_resolving_should_replay_its_frozen_identity_and_unblock_only_its_group()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var operationId = await RetainWriteAsync(cluster, client);
        var original = Assert.Single(cluster.Writes);
        var blocked = await Assert.ThrowsAsync<VsrLaneBlockedException>(() => StoreAsync(client, cluster.Token));
        Assert.Equal(operationId, blocked.OperationId);
        var alias = await Assert.ThrowsAsync<VsrLaneBlockedException>(() => client.StoreOffsetAsync(Consumer.New(3),
            Identifier.String("stream"), Identifier.String("topic"), 20, 0, cluster.Token));
        Assert.Equal(operationId, alias.OperationId);
        await StoreAsync(client, cluster.Token, partition: 1);
        await client.GetOffsetAsync(Consumer.New(3), Stream, Topic, 0, cluster.Token);
        await client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(5), cluster.Token);
        var replay = cluster.Writes.Last();
        Assert.Equal(original.RequestId, replay.RequestId);
        Assert.Equal(original.ClientId, replay.ClientId);
        Assert.Equal(original.Session, replay.Session);
        Assert.Equal(original.Context, replay.Context);
        Assert.Equal(original.Body, replay.Body);
        await StoreAsync(client, cluster.Token);
        Assert.True(cluster.Writes.Last().RequestId > operationId);
        await client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(1), cluster.Token);
        Assert.Equal(4, cluster.Writes.Count);
    }

    /// <summary>
    ///     A store under a fully zero context takes the lane of its route. Lane (0, 0) is the metadata lane, so a
    ///     retained metadata write never blocks a store of partition 0.
    /// </summary>
    [Fact]
    public async Task given_a_retained_metadata_write_when_storing_partition_0_under_a_fully_zero_context_should_store_it()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(cluster.Token);
        cluster.OnMetadata = request =>
        {
            cancellation.Cancel();
            return Reply(request.Operation, [], VsrError.TRANSIENT_NOT_COMMITTED);
        };
        var lost = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() =>
            client.CreateStreamAsync("created", token: cancellation.Token));
        cluster.OnMetadata = request => Result(request);

        await client.StoreOffsetAsync(Consumer.New(3), Stream, Topic, 10, 0, default(PartitionContext), cluster.Token);

        Assert.Equal(new PartitionContext(17, 0, 1), Assert.Single(cluster.Writes).Context);
        var blocked = await Assert.ThrowsAsync<VsrLaneBlockedException>(() =>
            client.CreateStreamAsync("again", token: cluster.Token));
        Assert.Equal(lost.OperationId, blocked.OperationId);
    }

    [Theory]
    [InlineData((byte)0, false)]
    [InlineData((byte)1, true)]
    [InlineData((byte)2, false)]
    public async Task given_an_uncertain_write_when_a_business_rejection_arrives_should_require_commit_proof(
        byte marker, bool committed)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var operationId = await RetainWriteAsync(cluster, client);
        cluster.OnWrite = request => Result(request, VsrError.FEATURE_UNAVAILABLE, marker);
        if (committed)
        {
            var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
                client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(5), cluster.Token));
            Assert.Equal(VsrError.FEATURE_UNAVAILABLE, error.StatusCode);
            Assert.True(error.Committed);
            cluster.OnWrite = request => Result(request);
            await StoreAsync(client, cluster.Token);
        }
        else
        {
            var error = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() =>
                client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(5), cluster.Token));
            Assert.Equal(operationId, error.OperationId);
            var blocked = await Assert.ThrowsAsync<VsrLaneBlockedException>(() => StoreAsync(client, cluster.Token));
            Assert.Equal(operationId, blocked.OperationId);
            await client.AbandonOperationAsync(operationId);
        }
        await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() => client.AbandonOperationAsync(operationId));
    }

    [Fact]
    public async Task given_an_uncertain_write_when_abandoned_should_release_admission_without_resending_it()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(maxOperations: 1);
        var operationId = await RetainWriteAsync(cluster, client);
        using var waiting = CancellationTokenSource.CreateLinkedTokenSource(cluster.Token);
        var other = StoreAsync(client, waiting.Token, partition: 1);
        await waiting.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => other);
        Assert.Single(cluster.Writes);
        await client.AbandonOperationAsync(operationId);
        await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() =>
            client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(1), cluster.Token));
        Assert.Single(cluster.Writes);
        await StoreAsync(client, cluster.Token, partition: 1);
        Assert.Equal(2, cluster.Writes.Count);
    }

    [Fact]
    public async Task given_an_uncertain_write_when_relogin_resets_the_session_should_forget_it_and_preserve_the_counter()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(maxOperations: 1);
        var operationId = await RetainWriteAsync(cluster, client);
        var original = Assert.Single(cluster.Writes);
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;
        await client.LogoutUserAsync(cluster.Token);
        await client.LoginUserAsync("other", "secret", cluster.Token);
        Assert.NotEqual(generation, ((ISessionGenerationProvider)client).SessionGeneration);
        await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() =>
            client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(1), cluster.Token));
        Assert.Single(cluster.Writes);
        await StoreAsync(client, cluster.Token);
        var replacement = cluster.Writes.Last();
        Assert.True(replacement.RequestId > operationId);
        Assert.NotEqual(original.ClientId, replacement.ClientId);
    }

    [Fact]
    public async Task given_an_uncertain_write_when_the_client_disconnects_should_forget_it()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var operationId = await RetainWriteAsync(cluster, client);

        await client.DisconnectAsync();
        await client.ConnectAsync(cluster.Token);

        await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() =>
            client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(1), cluster.Token));
        Assert.Single(cluster.Writes);
    }

    [Fact]
    public async Task given_a_refused_replay_when_disconnected_before_the_retry_should_report_not_retained()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var id = await RetainWriteAsync(cluster, client);
        cluster.OnWrite = request => Reply(request.Operation, [], VsrError.TRANSIENT_NOT_ACCEPTED);
        var refused = Signal();
        var resume = Signal();
        client.RefusalPauseHook = pause =>
        {
            refused.TrySetResult();
            resume.Task.Wait(TimeSpan.FromSeconds(5), cluster.Token);
            return pause;
        };
        var replay = client.ResolveOperationAsync(id, TimeSpan.FromSeconds(10), cluster.Token);
        try
        {
            await refused.Task.WaitAsync(TimeSpan.FromSeconds(3), cluster.Token);
            await client.DisconnectAsync().WaitAsync(TimeSpan.FromSeconds(3), cluster.Token);
        }
        finally
        {
            resume.TrySetResult();
        }

        await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() => replay);
    }

    [Fact]
    public async Task given_an_in_flight_resolve_when_disconnected_should_throw_operation_not_retained()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var operationId = await RetainWriteAsync(cluster, client);

        var replayHeld = Signal();
        var releaseReplay = Signal();
        cluster.HoldReply = request => request.Operation == (byte)VsrOperation.StoreConsumerOffset
            ? Hold(replayHeld, releaseReplay) : Task.CompletedTask;

        var resolveTask = client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(5), cluster.Token);
        await replayHeld.Task.WaitAsync(TimeSpan.FromSeconds(5), cluster.Token);

        await client.DisconnectAsync();
        releaseReplay.TrySetResult();

        await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() =>
            resolveTask.WaitAsync(TimeSpan.FromSeconds(5), cluster.Token));
    }

    [Fact]
    public async Task given_a_signed_in_client_when_it_connects_after_a_disconnect_should_sign_in_by_itself()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var registrations = cluster.Coordinator.Registrations;
        var logouts = 0;
        cluster.OnCoordinator = request =>
        {
            if (request.Operation == (byte)VsrOperation.Logout)
            {
                Interlocked.Increment(ref logouts);
            }

            return null;
        };

        await client.DisconnectAsync();
        await client.ConnectAsync(cluster.Token);
        await StoreAsync(client, cluster.Token);
        var connected = cluster.Coordinator.Registrations;
        await client.LoginUserAsync("user", "secret", cluster.Token);

        Assert.Equal(registrations + 1, connected);
        Assert.Equal(connected + 1, cluster.Coordinator.Registrations);
        Assert.Equal(1, Volatile.Read(ref logouts));
    }

    [Fact]
    public async Task given_a_running_connect_against_an_unreachable_port_when_disconnected_should_end_and_allow_next_connect()
    {
        var token = TestContext.Current.CancellationToken;
        ushort port;
        using (var probe = new MockNode())
        {
            port = probe.Port;
        }
        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{port}",
            Protocol = Protocol.Tcp,
            ReconnectionSettings = new ReconnectionSettings
            {
                Enabled = true,
                MaxRetries = 0,
                InitialDelay = TimeSpan.FromSeconds(5),
                MaxDelay = TimeSpan.FromSeconds(5)
            }
        }, NullLoggerFactory.Instance);

        var connecting = Signal();
        client.SubscribeConnectionEvents(change =>
        {
            if (change.CurrentState == ConnectionState.Connecting)
            {
                connecting.TrySetResult();
            }
            return Task.CompletedTask;
        });
        var firstConnect = client.ConnectAsync(token);
        await connecting.Task.WaitAsync(TimeSpan.FromSeconds(2), token);

        await client.DisconnectAsync();
        await Assert.ThrowsAsync<NotConnectedException>(() =>
            firstConnect.WaitAsync(TimeSpan.FromSeconds(2), token));

        using var node = new MockNode(port);
        node.Serve(Answer);
        await client.ConnectAsync(token).WaitAsync(TimeSpan.FromSeconds(2), token);
        Assert.Equal(ConnectionState.Connected, client.State);
    }

    [Fact]
    public async Task given_a_connect_waiting_for_cluster_metadata_when_disconnected_should_end_and_allow_next_connect()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        var holdRoster = 1;
        var rosterHeld = Signal();
        node.Serve(request =>
        {
            if (request.Code == GET_CLUSTER_METADATA_CODE && Interlocked.Exchange(ref holdRoster, 0) == 1)
            {
                rosterHeld.TrySetResult();
                return null;
            }
            return request.Code == GET_CLUSTER_METADATA_CODE
                ? StandaloneRoster(node.Port)
                : Answer(request);
        });

        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp,
            AutoLoginSettings = AutoLoginSettings.For("user", "secret"),
            ReconnectionSettings = new ReconnectionSettings
            {
                Enabled = true,
                MaxRetries = 0,
                InitialDelay = TimeSpan.FromMilliseconds(10),
                WaitAfterReconnect = TimeSpan.Zero
            }
        }, NullLoggerFactory.Instance);

        var firstConnect = client.ConnectAsync(token);
        await rosterHeld.Task.WaitAsync(TimeSpan.FromSeconds(2), token);

        await client.DisconnectAsync();
        await Assert.ThrowsAsync<NotConnectedException>(() =>
            firstConnect.WaitAsync(TimeSpan.FromSeconds(2), token));

        await client.ConnectAsync(token).WaitAsync(TimeSpan.FromSeconds(2), token);
        await client.PingAsync(token);
    }

    [Fact]
    public async Task given_a_metadata_watermark_when_disconnecting_should_forget_the_previous_cluster_commit()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        cluster.BeforeReply = (request, reply) =>
        {
            if (request.Operation == (byte)VsrOperation.DeleteStream)
            {
                BinaryPrimitives.WriteUInt64LittleEndian(reply.AsSpan(VsrHeader.REPLY_OP_OFFSET), 47);
                BinaryPrimitives.WriteUInt64LittleEndian(reply.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET), 47);
            }
        };
        await client.DeleteStreamAsync(Stream, cluster.Token);
        var provider = (IConsumerGroupAssignmentProvider)client;
        Assert.Equal(47UL, provider.MetadataWatermark);
        await client.DisconnectAsync();
        Assert.Equal(0UL, provider.MetadataWatermark);
    }

    [Fact]
    public async Task given_a_metadata_watermark_when_the_session_resets_should_preserve_it_and_reject_old_reader_updates()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        cluster.BeforeReply = (request, reply) =>
        {
            if (request.Operation == (byte)VsrOperation.DeleteStream)
            {
                BinaryPrimitives.WriteUInt64LittleEndian(reply.AsSpan(VsrHeader.REPLY_OP_OFFSET), 47);
                BinaryPrimitives.WriteUInt64LittleEndian(reply.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET), 47);
            }
        };
        await client.DeleteStreamAsync(Stream, cluster.Token);
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;
        var observe = typeof(TcpMessageStream).GetMethod("ObserveMetadataCommit", BindingFlags.Instance | BindingFlags.NonPublic)!
            .CreateDelegate<Action<ulong, ulong>>(client);
        await client.LogoutUserAsync(cluster.Token);
        await client.LoginUserAsync("other", "secret", cluster.Token);
        observe(999, generation);
        ulong observedFloor = 0;
        cluster.BeforeReply = (request, _) =>
        {
            if (request.Code == CommandCodes.GET_CLUSTER_METADATA_CODE)
            {
                observedFloor = request.Context.MetadataOp;
            }
        };
        await client.GetClusterMetadataAsync(cluster.Token);
        Assert.Equal(47UL, observedFloor);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task given_a_progress_poll_when_its_outcome_is_uncertain_should_not_replay_it_and_block_only_a_commit(
        bool autoCommit, bool next)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        cluster.OnPoll = request => Reply(request.Operation, [], VsrError.TRANSIENT_NOT_COMMITTED);
        var error = await Assert.ThrowsAnyAsync<VsrRequestOutcomeUnknownException>(() => client.PollMessagesAsync(
            Stream, Topic, 0, Consumer.New(3), next ? PollingStrategy.Next() : PollingStrategy.Offset(0), 1,
            autoCommit, cluster.Token));
        Assert.Single(cluster.Polls);
        if (autoCommit)
        {
            // The poll may have stored its offset, so its partition waits for the caller to abandon it.
            var uncertain = Assert.IsType<VsrFetchProgressUncertainException>(error);
            var blocked = await Assert.ThrowsAsync<VsrPartitionLaneBlockedException>(() =>
                StoreAsync(client, cluster.Token));
            Assert.Equal(uncertain.OperationId, blocked.OperationId);
            Assert.Empty(cluster.Writes);
            await client.AbandonOperationAsync(blocked.OperationId);
        }
        else
        {
            Assert.Null(error.OperationId);
        }

        await StoreAsync(client, cluster.Token);
        Assert.Single(cluster.Writes);
    }

    [Fact]
    public async Task given_a_retained_group_when_polling_should_block_progress_but_allow_a_pure_read()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var operationId = await RetainWriteAsync(cluster, client);
        var blocked = await Assert.ThrowsAsync<VsrLaneBlockedException>(() => client.PollMessagesAsync(
            Stream, Topic, 0, Consumer.New(3), PollingStrategy.Next(), 1, false, cluster.Token));
        Assert.Equal(operationId, blocked.OperationId);
        await client.PollMessagesAsync(Stream, Topic, 0, Consumer.New(3), PollingStrategy.Offset(0), 1, false,
            cluster.Token);
        Assert.Single(cluster.Polls);
        await client.AbandonOperationAsync(operationId);
    }

    [Fact]
    public async Task given_a_running_replay_when_the_owner_resolves_concurrently_should_return_the_proved_outcome()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var operationId = await RetainWriteAsync(cluster, client);
        Task? owner = null;
        cluster.OnWrite = request =>
        {
            // The replay holds the operation, so this resolve waits for its outcome.
            owner ??= client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(5), cluster.Token);
            return Result(request);
        };

        await client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(5), cluster.Token);

        Assert.NotNull(owner);
        await owner;
        Assert.Equal(2, cluster.Writes.Count);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task given_a_running_replay_when_abandoned_should_free_its_slot_and_keep_its_lane_until_the_replay_ends(bool proved)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(maxOperations: 1);
        var operationId = await RetainWriteAsync(cluster, client);
        var replaying = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var answer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.OnWrite = request =>
        {
            if (request.RequestId != operationId)
            {
                return Result(request);
            }
            replaying.TrySetResult();
            answer.Task.Wait(cluster.Token);
            return Result(request, marker: proved ? VsrHeader.COMMITTED_RESULT_MARKER : (byte)0);
        };
        var resolving = Record.ExceptionAsync(() =>
            client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(5), cluster.Token));
        try
        {
            await replaying.Task.WaitAsync(cluster.Token);
            await client.AbandonOperationAsync(operationId);
            await client.DeleteStreamAsync(Stream, cluster.Token).WaitAsync(TimeSpan.FromSeconds(2), cluster.Token);
            using var shortDeadline = CancellationTokenSource.CreateLinkedTokenSource(cluster.Token);
            shortDeadline.CancelAfter(TimeSpan.FromMilliseconds(100));

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => StoreAsync(client, shortDeadline.Token));
        }
        finally
        {
            answer.TrySetResult();
        }

        var outcome = await resolving;
        if (proved)
        {
            Assert.Null(outcome);
            await client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(1), cluster.Token);
        }
        else
        {
            Assert.Equal(operationId, Assert.IsType<VsrRequestOutcomeUnknownException>(outcome).OperationId);
            await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() =>
                client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(1), cluster.Token));
        }
        await StoreAsync(client, cluster.Token, partition: 1);
        await StoreAsync(client, cluster.Token);
        var writes = cluster.Writes.ToArray();
        Assert.Equal(4, writes.Length);
        Assert.Equal(operationId, writes[1].RequestId);
        Assert.True(writes[3].RequestId > operationId);
    }

    [Fact]
    public async Task given_more_proved_replays_than_the_operation_limit_when_resolving_after_a_reset_should_keep_only_the_newest()
    {
        const int Limit = 2;
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(maxOperations: Limit);
        var proved = new List<ulong>();
        foreach (var status in new[] { 0, VsrError.HISTORY_UNAVAILABLE, 0 })
        {
            var operationId = await RetainWriteAsync(cluster, client);
            cluster.OnWrite = request => Result(request, status);
            await Record.ExceptionAsync(() =>
                client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(5), cluster.Token));
            proved.Add(operationId);
        }
        var writes = cluster.Writes.Count;

        await client.LogoutUserAsync(cluster.Token);
        await client.LoginUserAsync("user", "secret", cluster.Token);

        var rejection = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
            client.ResolveOperationAsync(proved[1], TimeSpan.FromSeconds(1), cluster.Token));
        Assert.Equal(VsrError.HISTORY_UNAVAILABLE, rejection.StatusCode);
        Assert.True(rejection.Committed);
        await client.ResolveOperationAsync(proved[2], TimeSpan.FromSeconds(1), cluster.Token);
        await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() =>
            client.ResolveOperationAsync(proved[0], TimeSpan.FromSeconds(1), cluster.Token));
        Assert.Equal(writes, cluster.Writes.Count);
    }

    [Fact]
    public async Task given_a_healthy_progress_poll_when_heartbeats_time_out_should_keep_its_connection_and_reply()
    {
        const int HeartbeatsWhileHeld = 3;
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(heartbeat: TimeSpan.FromMilliseconds(25));
        await cluster.UntilAsync(() => cluster.Primary.Pings > 0);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cluster.OnPoll = request =>
        {
            started.TrySetResult();
            release.Task.GetAwaiter().GetResult();
            return Reply(request.Operation, new byte[40]);
        };
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;
        var poll = client.PollMessagesAsync(Stream, Topic, 0, Consumer.New(3), PollingStrategy.Next(), 1,
            true, cluster.Token);
        try
        {
            await started.Task.WaitAsync(cluster.Token);
            var coordinatorPings = cluster.Coordinator.Pings;
            await cluster.UntilAsync(() => cluster.Coordinator.Pings >= coordinatorPings + HeartbeatsWhileHeld);
            Assert.False(poll.IsCompleted, "A delayed heartbeat must not fail the in-flight progress poll.");
            release.TrySetResult();
            await poll;

            Assert.Single(cluster.Polls);
            Assert.Equal(1, cluster.Primary.Connections);
            Assert.Equal(1, cluster.Primary.Requests(CommandCodes.BIND_SESSION_CODE));
            Assert.Equal(generation, ((ISessionGenerationProvider)client).SessionGeneration);
            await StoreAsync(client, cluster.Token);
            Assert.Single(cluster.Writes);
            Assert.Equal(1, cluster.Primary.Connections);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Fact]
    public async Task given_a_lost_metadata_link_when_another_replica_is_ready_should_keep_heartbeats_and_refresh_the_leader()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(heartbeat: TimeSpan.FromMilliseconds(25));
        await cluster.UntilAsync(() => cluster.Primary.Pings > 0);
        Assert.Equal(1, cluster.Primary.Requests(CommandCodes.BIND_SESSION_CODE));
        Assert.Equal(0, cluster.Primary.Registrations);
        var events = new ConcurrentQueue<ConnectionState>();
        client.SubscribeConnectionEvents(change =>
        {
            events.Enqueue(change.CurrentState);
            return Task.CompletedTask;
        });
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;
        var pings = cluster.Primary.Pings;
        cluster.PrimaryLeads = true;
        cluster.Coordinator.Kill();
        await cluster.UntilAsync(() => cluster.Primary.Pings > pings);
        await client.DeleteStreamAsync(Stream, cluster.Token);
        Assert.Equal($"127.0.0.1:{cluster.Primary.Port}", client.GetCurrentAddress());
        Assert.Equal(generation, ((ISessionGenerationProvider)client).SessionGeneration);
        Assert.DoesNotContain(ConnectionState.Disconnected, events);
        Assert.Equal(0, cluster.Primary.Registrations);
    }

    [Fact]
    public async Task given_a_logged_out_client_when_idle_should_stop_heartbeats_and_all_replica_links()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(heartbeat: TimeSpan.FromMilliseconds(20));
        await cluster.UntilAsync(() => cluster.Primary.Pings > 0 && cluster.Coordinator.Pings > 0);
        var states = new ConcurrentQueue<ConnectionState>();
        client.SubscribeConnectionEvents(change =>
        {
            states.Enqueue(change.CurrentState);
            return Task.CompletedTask;
        });
        await client.LogoutUserAsync(cluster.Token);
        await client.DrainConnectionEventsAsync(cluster.Token);
        Assert.Equal(ConnectionState.Disconnected, client.State);
        Assert.DoesNotContain(ConnectionState.Connected, states);
        var primaryPings = cluster.Primary.Pings;
        var coordinatorPings = cluster.Coordinator.Pings;
        await Task.Delay(100, cluster.Token);
        Assert.Equal(primaryPings, cluster.Primary.Pings);
        Assert.Equal(coordinatorPings, cluster.Coordinator.Pings);
        var primaryConnections = cluster.Primary.Connections;
        var coordinatorConnections = cluster.Coordinator.Connections;
        await Task.Delay(100, cluster.Token);
        Assert.Equal(primaryConnections, cluster.Primary.Connections);
        Assert.Equal(coordinatorConnections, cluster.Coordinator.Connections);
        await client.LoginUserAsync("user", "secret", cluster.Token);
        await cluster.UntilAsync(() => cluster.Primary.Pings > primaryPings && cluster.Coordinator.Pings > coordinatorPings);
        Assert.Equal(2, cluster.Coordinator.Registrations);
        Assert.Equal(0, cluster.Primary.Registrations);
    }

    [Fact]
    public async Task given_a_never_connected_client_when_logging_in_twice_should_fail_both_with_not_connected_and_emit_no_events()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        node.Serve(Answer);
        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp
        }, NullLoggerFactory.Instance);
        var events = new ConcurrentQueue<ConnectionStateChangedEventArgs>();
        client.SubscribeConnectionEvents(change =>
        {
            events.Enqueue(change);
            return Task.CompletedTask;
        });

        await Assert.ThrowsAsync<NotConnectedException>(() => client.LoginUserAsync("user", "secret", token));
        await Assert.ThrowsAsync<NotConnectedException>(() => client.LoginUserAsync("user", "secret", token));
        await Assert.ThrowsAsync<NotConnectedException>(() => client.LoginWithPersonalAccessTokenAsync("pat-token", token));
        await client.DrainConnectionEventsAsync(token);

        Assert.Equal(ConnectionState.Disconnected, client.State);
        Assert.Empty(events);
        Assert.Equal(0, node.Connections);
    }

    [Fact]
    public async Task given_a_recovery_whose_new_session_is_immediately_evicted_when_recovery_still_runs_should_recover_again()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(heartbeat: TimeSpan.FromMilliseconds(25));
        await cluster.UntilAsync(() => Binds(cluster) == 1);

        var registrations = new ConcurrentQueue<MockRequest>();
        cluster.OnRegister = request =>
        {
            registrations.Enqueue(request);
            return Answer(request);
        };

        var recoveryFinishing = Signal();
        var releaseRecovery = Signal();
        var heldOnce = 0;
        var secondSessionRejected = Signal();
        client.BeforeRecoveryExitHook = async () =>
        {
            if (Interlocked.Exchange(ref heldOnce, 1) == 0)
            {
                recoveryFinishing.TrySetResult();
                await releaseRecovery.Task.WaitAsync(TimeSpan.FromSeconds(5), cluster.Token);
            }
        };

        cluster.OnBind = request =>
        {
            if (registrations.Count == 1 && request.ClientId == registrations.First().ClientId)
            {
                secondSessionRejected.TrySetResult();
                return Reply(request.Operation, [], VsrError.UNAUTHENTICATED);
            }
            return Answer(request);
        };

        cluster.PingEviction = EvictionReason.SessionError;
        await Assert.ThrowsAnyAsync<Exception>(() => client.PingAsync(cluster.Token));
        cluster.PingEviction = null;

        await recoveryFinishing.Task.WaitAsync(TimeSpan.FromSeconds(5), cluster.Token);
        await secondSessionRejected.Task.WaitAsync(TimeSpan.FromSeconds(5), cluster.Token);
        var pending = typeof(TcpMessageStream).GetField("_pendingRecoveryGeneration",
            BindingFlags.Instance | BindingFlags.NonPublic)!;
        await cluster.UntilAsync(() => pending.GetValue(client) is not null);
        releaseRecovery.TrySetResult();

        await cluster.UntilAsync(() => registrations.Count >= 2);
        await StoreAsync(client, cluster.Token);
        Assert.True(registrations.Count >= 2);
    }

    [Fact]
    public async Task given_a_session_eviction_when_idle_should_run_one_recovery_and_preserve_the_request_counter()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(heartbeat: TimeSpan.FromMilliseconds(25));
        await StoreAsync(client, cluster.Token);
        var original = Assert.Single(cluster.Writes);
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;
        cluster.OnBind = request => request.ClientId == original.ClientId
            ? Reply(request.Operation, [], VsrError.UNAUTHENTICATED) : Answer(request);
        cluster.PingEviction = EvictionReason.NoSession;
        await UntilSessionReplacedAsync(cluster, client);
        await StoreAsync(client, cluster.Token);
        Assert.NotEqual(generation, ((ISessionGenerationProvider)client).SessionGeneration);
        Assert.Equal(2, cluster.Coordinator.Registrations);
        Assert.Equal(0, cluster.Primary.Registrations);
        Assert.True(cluster.Writes.Last().RequestId > original.RequestId);
        Assert.NotEqual(cluster.Writes.Last().ClientId, original.ClientId);
    }

    [Theory]
    [InlineData((byte)EvictionReason.StaleClient)]
    [InlineData((byte)EvictionReason.NoSession)]
    public async Task given_a_detached_session_when_idle_should_bind_the_same_session_on_a_new_link(byte reason)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(heartbeat: TimeSpan.FromMilliseconds(25));
        await StoreAsync(client, cluster.Token);
        var original = Assert.Single(cluster.Writes);
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;

        cluster.PingEviction = (EvictionReason)reason;
        await cluster.UntilAsync(() => Binds(cluster) > 1);
        await StoreAsync(client, cluster.Token);

        Assert.Equal(1, cluster.Coordinator.Registrations);
        Assert.Equal(2, Binds(cluster));
        Assert.Equal(generation, ((ISessionGenerationProvider)client).SessionGeneration);
        Assert.Equal(original.ClientId, cluster.Writes.Last().ClientId);
        Assert.True(cluster.Writes.Last().RequestId > original.RequestId);
    }

    [Theory]
    [InlineData(true, (byte)EvictionReason.StaleClient)]
    [InlineData(false, (byte)EvictionReason.StaleClient)]
    [InlineData(true, (byte)EvictionReason.NoSession)]
    [InlineData(false, (byte)EvictionReason.NoSession)]
    public async Task given_a_detached_mutation_should_replay_it_over_the_same_session(bool send, byte reason)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;
        await cluster.UntilAsync(() => Binds(cluster) == 1);
        var writes = AnswerWrites(cluster, send, _ => Eviction((EvictionReason)reason));

        await WriteAsync(client, send, cluster.Token);

        var attempts = writes.ToArray();
        Assert.Equal(2, attempts.Length);
        Assert.Equal(attempts[0].RequestId, attempts[1].RequestId);
        Assert.Equal(attempts[0].ClientId, attempts[1].ClientId);
        Assert.Equal(2, Binds(cluster));
        Assert.Equal(1, cluster.Coordinator.Registrations);
        Assert.Equal(generation, ((ISessionGenerationProvider)client).SessionGeneration);
    }

    [Theory]
    [InlineData((byte)EvictionReason.NoSession, true)]
    [InlineData((byte)EvictionReason.NoSession, false)]
    [InlineData((byte)EvictionReason.SessionError, true)]
    [InlineData((byte)EvictionReason.SessionError, false)]
    [InlineData((byte)EvictionReason.UserInactive, true)]
    [InlineData((byte)EvictionReason.UserInactive, false)]
    [InlineData((byte)EvictionReason.SessionTooLow, true)]
    [InlineData((byte)EvictionReason.SessionTooLow, false)]
    [InlineData((byte)EvictionReason.SessionReleaseMismatch, true)]
    [InlineData((byte)EvictionReason.SessionReleaseMismatch, false)]
    public async Task given_a_session_eviction_of_a_written_mutation_should_end_uncertain_until_the_session_resets(
        byte reason, bool send)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var writes = AnswerWrites(cluster, send, _ => Eviction((EvictionReason)reason));
        cluster.OnBind = request => writes.TryPeek(out var first) && request.ClientId == first.ClientId
            ? Reply(request.Operation, [], VsrError.UNAUTHENTICATED) : Answer(request);

        var error = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() =>
            WriteAsync(client, send, cluster.Token));

        var written = Assert.Single(writes);
        Assert.Equal(written.RequestId, error.OperationId);
        await UntilSessionReplacedAsync(cluster, client);
        await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() =>
            client.ResolveOperationAsync(written.RequestId, TimeSpan.FromSeconds(1), cluster.Token));
        await WriteAsync(client, send, cluster.Token);
        Assert.NotEqual(written.ClientId, writes.Last().ClientId);
    }

    [Theory]
    [InlineData("stale client")]
    [InlineData("eviction")]
    [InlineData("failed sign-in")]
    public async Task given_a_lost_reply_when_the_session_then_ends_should_end_uncertain(string end)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        // A partition read waits until the primary link has bound, so OnBind sees only binds after the lost reply.
        await client.GetOffsetAsync(Consumer.New(3), Stream, Topic, 0, cluster.Token);
        // The session ends the way it ends for a deactivated or deleted user: every later bind and sign-in is refused.
        cluster.OnBind = request => Volatile.Read(ref cluster.RejectRegister)
            ? Reply(request.Operation, [], VsrError.UNAUTHENTICATED) : Answer(request);
        cluster.OnWrite = request =>
        {
            var replay = cluster.Writes.Count > 1;
            if (replay || end == "failed sign-in")
            {
                Volatile.Write(ref cluster.RejectRegister, true);
            }
            if (!replay)
            {
                throw new IOException("The reply is lost.");
            }
            return end == "stale client"
                ? Reply(request.Operation, [], VsrError.STALE_CLIENT) : Eviction(EvictionReason.UserInactive);
        };

        var error = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => StoreAsync(client, cluster.Token));

        var written = cluster.Writes.First();
        Assert.Equal(written.RequestId, error.OperationId);
        Assert.Equal(end == "failed sign-in" ? 1 : 2, cluster.Writes.Count);
        Assert.All(cluster.Writes, write => Assert.Equal((written.ClientId, written.RequestId),
            (write.ClientId, write.RequestId)));
        await cluster.UntilAsync(() => cluster.Coordinator.Registrations == 2);
        await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() =>
            client.ResolveOperationAsync(written.RequestId, TimeSpan.FromSeconds(1), cluster.Token));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task given_a_call_waiting_for_an_operation_slot_when_the_session_ends_should_wait_for_the_next_one(
        bool signsIn)
    {
        const int DeadlineMs = 3_000;
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(maxOperations: 1);
        // Both routes are known, so the second write only waits for the slot that the first one holds.
        await client.GetOffsetAsync(Consumer.New(3), Stream, Topic, 0, cluster.Token);
        await client.GetOffsetAsync(Consumer.New(3), Stream, Topic, 1, cluster.Token);
        var sent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var evict = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var signIn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (signsIn)
        {
            signIn.SetResult();
        }
        cluster.OnWrite = request =>
        {
            if (cluster.Writes.Count > 1)
            {
                return Result(request);
            }
            sent.SetResult();
            return Eviction(EvictionReason.SessionError);
        };
        cluster.HoldReply = request => request.Operation switch
        {
            (byte)VsrOperation.StoreConsumerOffset => evict.Task,
            (byte)VsrOperation.Register => signIn.Task,
            _ => Task.CompletedTask
        };
        try
        {
            var first = StoreAsync(client, cluster.Token);
            await sent.Task.WaitAsync(cluster.Token);
            // The recovery sign-in that never ends has a 30 s deadline of its own, so only a call deadline far
            // below it ends the call while that sign-in still runs.
            var second = signsIn
                ? StoreAsync(client, cluster.Token, partition: 1)
                : SendWithinAsync(client, CommandCodes.STORE_CONSUMER_OFFSET_CODE,
                    TcpContracts.UpdateOffset(Stream, Topic, Consumer.New(3), 10, 1),
                    TimeSpan.FromMilliseconds(DeadlineMs), cluster.Token);
            await cluster.UntilAsync(() => client.Mutations.BudgetWaiterCount == 1);
            evict.SetResult();

            var error = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => first);
            Assert.Equal(cluster.Writes.First().RequestId, error.OperationId);
            if (signsIn)
            {
                await second;
                var writes = cluster.Writes.ToArray();
                Assert.Equal(2, writes.Length);
                Assert.NotEqual(writes[0].ClientId, writes[1].ClientId);
                Assert.Equal(2, cluster.Coordinator.Registrations);
            }
            else
            {
                var refusal = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => second);
                Assert.Equal(VsrError.TRANSIENT_NOT_ACCEPTED, refusal.StatusCode);
                Assert.False(refusal.FromServer);
                Assert.Single(cluster.Writes);
            }
        }
        finally
        {
            evict.TrySetResult();
            signIn.TrySetResult();
        }
    }

    [Fact]
    public async Task given_an_admitted_mutation_when_the_session_recovers_before_it_is_sent_should_send_it_once_under_the_new_session()
    {
        using var cluster = new RecoveryCluster();
        var refuse = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var binds = 0;
        UInt128 replaced = default;
        // The link of the partition primary binds only after the write holds its lane, and the refused bind ends
        // the session.
        cluster.OnBind = request =>
        {
            if (Interlocked.Increment(ref binds) > 1)
            {
                return Answer(request);
            }
            replaced = request.ClientId;
            return Reply(request.Operation, [], VsrError.UNAUTHENTICATED);
        };
        cluster.HoldReply = request =>
            request.Code == CommandCodes.BIND_SESSION_CODE ? refuse.Task : Task.CompletedTask;
        using var client = await cluster.ConnectAsync();
        try
        {
            var store = StoreAsync(client, cluster.Token);
            await cluster.UntilAsync(() => client.Mutations.OperationCount == 1);
            refuse.SetResult();

            await store;
        }
        finally
        {
            refuse.TrySetResult();
        }

        var write = Assert.Single(cluster.Writes);
        Assert.NotEqual(replaced, write.ClientId);
        Assert.Equal(2, cluster.Coordinator.Registrations);
        Assert.Equal(0, client.Mutations.OperationCount);
    }

    [Fact]
    public async Task given_reconnection_off_when_the_session_ends_before_an_admitted_mutation_is_sent_should_end_it_at_once()
    {
        using var cluster = new RecoveryCluster();
        var binding = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // The link of the partition primary does not bind, so the write holds its lane and waits for that link.
        cluster.OnBind = request =>
        {
            binding.TrySetResult();
            return Answer(request);
        };
        cluster.HoldReply = request =>
            request.Code == CommandCodes.BIND_SESSION_CODE ? release.Task : Task.CompletedTask;
        using var client = await cluster.ConnectAsync(reconnect: false);
        try
        {
            var store = StoreAsync(client, cluster.Token);
            await binding.Task.WaitAsync(cluster.Token);
            await cluster.UntilAsync(() => client.Mutations.OperationCount == 1);
            cluster.PingEviction = EvictionReason.SessionError;

            // No sign-in follows the eviction, so the client stops and the write ends at once as not connected,
            // like any call that nothing reconnects for.
            await Assert.ThrowsAnyAsync<Exception>(() => client.PingAsync(cluster.Token));
            await Assert.ThrowsAsync<NotConnectedException>(() => store);
        }
        finally
        {
            release.TrySetResult();
        }

        Assert.Empty(cluster.Writes);
        Assert.Equal(0, client.Mutations.OperationCount);
    }

    [Fact]
    public async Task given_reconnection_off_when_the_session_ends_while_a_read_waits_for_its_link_should_end_it_at_once()
    {
        using var cluster = new RecoveryCluster();
        var binding = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // The link of the partition primary does not bind, so the read waits for that link.
        cluster.OnBind = request =>
        {
            binding.TrySetResult();
            return Answer(request);
        };
        cluster.HoldReply = request =>
            request.Code == CommandCodes.BIND_SESSION_CODE ? release.Task : Task.CompletedTask;
        using var client = await cluster.ConnectAsync(reconnect: false);
        try
        {
            var poll = PollAsync(client, cluster.Token);
            await binding.Task.WaitAsync(cluster.Token);
            await cluster.UntilAsync(() => cluster.Coordinator.Requests(CommandCodes.GET_PARTITION_ROUTE_CODE) > 0);
            cluster.PingEviction = EvictionReason.SessionError;

            await Assert.ThrowsAnyAsync<Exception>(() => client.PingAsync(cluster.Token));
            await Assert.ThrowsAsync<NotConnectedException>(() => poll).WaitAsync(cluster.Token);
        }
        finally
        {
            release.TrySetResult();
        }

        Assert.Empty(cluster.Polls);
    }

    [Fact]
    public async Task given_a_read_waiting_for_a_session_recovery_when_the_client_is_disposed_should_end_it_as_disposed()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var registering = Signal();
        var release = Signal();
        // The recovery register gets no reply, so the read waits for the recovery.
        cluster.HoldReply = request => request.Operation == (byte)VsrOperation.Register
            ? Hold(registering, release) : Task.CompletedTask;
        cluster.PingEviction = EvictionReason.SessionError;
        await Assert.ThrowsAnyAsync<Exception>(() => client.PingAsync(cluster.Token));
        await registering.Task.WaitAsync(cluster.Token);
        try
        {
            var poll = PollAsync(client, cluster.Token);

            client.Dispose();

            await Assert.ThrowsAsync<ObjectDisposedException>(() => poll).WaitAsync(cluster.Token);
        }
        finally
        {
            release.TrySetResult();
        }

        Assert.Empty(cluster.Polls);
    }

    [Theory]
    [InlineData("invalid credentials")]
    [InlineData("malformed login")]
    [InlineData("eviction after the bind")]
    public async Task given_a_failed_recovery_sign_in_when_a_mutation_waits_should_end_it_and_forget_only_a_refused_credential(
        string failure)
    {
        using var cluster = new RecoveryCluster();
        var malformed = failure == "malformed login";
        var refused = malformed || failure == "invalid credentials";
        var binding = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var signIn = new TaskCompletionSource<MockRequest>(TaskCreationOptions.RunContinuationsAsynchronously);
        var storeRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // The link of the partition primary does not bind, so the write holds its lane and waits for that link.
        cluster.OnBind = request =>
        {
            binding.TrySetResult();
            return Answer(request);
        };
        cluster.HoldReply = request =>
            request.Code == CommandCodes.BIND_SESSION_CODE ? release.Task : Task.CompletedTask;
        using var client = await cluster.ConnectAsync();
        try
        {
            var store = StoreAsync(client, cluster.Token);
            await binding.Task.WaitAsync(cluster.Token);
            await cluster.UntilAsync(() => client.Mutations.OperationCount == 1);
            if (refused)
            {
                cluster.RegisterRefusal = malformed ? EvictionReason.MalformedLogin : EvictionReason.InvalidCredentials;
                cluster.RejectRegister = true;
            }
            else
            {
                // The server accepts the sign-in and ends the new session at the next read, which refuses no
                // credential. The store reads the roster on the link of the sign-in too. After the bind, its read
                // could take the eviction meant for the recovery, so the sign-in waits until that read arrived.
                cluster.RosterEviction = EvictionReason.SessionError;
                cluster.OnRoster = _ =>
                {
                    storeRead.TrySetResult();
                    return null;
                };
                cluster.Parks = request => request.Operation == (byte)VsrOperation.Register
                                           && signIn.TrySetResult(request);
            }
            cluster.PingEviction = EvictionReason.SessionError;

            await Assert.ThrowsAnyAsync<Exception>(() => client.PingAsync(cluster.Token));

            if (refused)
            {
                var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => store);
                Assert.Equal(VsrError.UNAUTHENTICATED, error.StatusCode);
                Assert.False(error.FromServer);
                var refusal = Assert.IsType<IggyInvalidStatusCodeException>(error.InnerException);
                Assert.Equal(malformed ? VsrError.INVALID_FORMAT : VsrError.INVALID_CREDENTIALS, refusal.StatusCode);
                Assert.True(refusal.FromServer);
            }
            else
            {
                await storeRead.Task.WaitAsync(cluster.Token);
                var register = await signIn.Task.WaitAsync(cluster.Token);
                await cluster.Coordinator.AnswerParkedAsync(register, Answer(register));
                await Assert.ThrowsAsync<NotConnectedException>(() => store);
            }
        }
        finally
        {
            release.TrySetResult();
        }

        Assert.Empty(cluster.Writes);
        Assert.Equal(2, cluster.Coordinator.Registrations);
        // Only a refused credential is forgotten, so a connect signs in again with any other.
        await client.ConnectAsync(cluster.Token);
        Assert.Equal(refused ? 2 : 3, cluster.Coordinator.Registrations);
    }

    [Fact]
    public async Task given_auto_login_when_the_caller_signed_in_as_another_user_should_recover_as_that_user()
    {
        using var cluster = new RecoveryCluster();
        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{cluster.Coordinator.Port}",
            Protocol = Protocol.Tcp,
            HeartbeatInterval = TimeSpan.FromMilliseconds(25),
            AutoLoginSettings = AutoLoginSettings.For("user", "secret"),
            ReconnectionSettings = new ReconnectionSettings
            {
                Enabled = true,
                InitialDelay = TimeSpan.FromMilliseconds(1),
                WaitAfterReconnect = TimeSpan.Zero
            }
        }, NullLoggerFactory.Instance);
        await client.ConnectAsync(cluster.Token);
        await client.LoginUserAsync("other", "secret", cluster.Token);
        var registrations = new ConcurrentQueue<MockRequest>();
        cluster.BeforeReply = (request, _) =>
        {
            if (request.Operation == (byte)VsrOperation.Register)
            {
                registrations.Enqueue(request);
            }
        };

        cluster.PingEviction = EvictionReason.SessionError;
        await cluster.UntilAsync(() => !registrations.IsEmpty);
        await StoreAsync(client, cluster.Token);

        var registration = Assert.Single(registrations);
        Assert.Equal(LoginRegister.Serialize("other", "secret", LoginRegister.ReadBindSecret(registration.Body)),
            registration.Body);
        Assert.Equal(registration.ClientId, Assert.Single(cluster.Writes).ClientId);
        // An explicit sign-out leaves the client nothing to sign in as by itself, auto login included.
        await client.LogoutUserAsync(cluster.Token);
        var signedIn = cluster.Coordinator.Registrations;
        await client.ConnectAsync(cluster.Token);
        Assert.Equal(signedIn, cluster.Coordinator.Registrations);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task given_an_unbound_mutation_when_the_bind_succeeds_should_replay_the_same_request(bool send)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var writes = AnswerWrites(cluster, send, request => Reply(request.Operation, [], VsrError.UNAUTHENTICATED));

        await WriteAsync(client, send, cluster.Token);

        var attempts = writes.ToArray();
        Assert.Equal(2, attempts.Length);
        Assert.Equal(attempts[0].RequestId, attempts[1].RequestId);
        Assert.Equal(attempts[0].ClientId, attempts[1].ClientId);
        Assert.Equal(attempts[0].Body, attempts[1].Body);
        Assert.Equal(1, cluster.Coordinator.Registrations);
    }

    [Theory]
    [InlineData(true, VsrError.STALE_CLIENT)]
    [InlineData(false, VsrError.STALE_CLIENT)]
    [InlineData(true, VsrError.UNAUTHENTICATED)]
    [InlineData(false, VsrError.UNAUTHENTICATED)]
    public async Task given_a_detached_link_when_the_bind_succeeds_should_preserve_unrelated_retained_operations(
        bool metadata, int status)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        await cluster.UntilAsync(() => Binds(cluster) == 1);
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;
        await client.PollMessagesAsync(Stream, Topic, null, Consumer.Group(4), PollingStrategy.Next(), 1, false,
            cluster.Token);
        var operationId = await RetainWriteAsync(cluster, client);
        var original = Assert.Single(cluster.Writes);
        var refusals = 0;
        cluster.OnMetadata = cluster.OnWrite = request => Interlocked.Increment(ref refusals) == 1
            ? Reply(request.Operation, [], (uint)status) : Result(request);

        Task MutateAsync() => metadata ? client.DeleteStreamAsync(Stream, cluster.Token)
            : StoreAsync(client, cluster.Token, partition: 1);
        if (status == VsrError.STALE_CLIENT)
        {
            var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(MutateAsync);
            Assert.Equal(status, error.StatusCode);
            Assert.False(error.Committed);
        }
        else
        {
            await MutateAsync();
        }
        cluster.OnMetadata = cluster.OnWrite = request => Result(request);
        await cluster.UntilAsync(() => Binds(cluster) == 2);
        await client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(5), cluster.Token);
        await client.PingAsync(cluster.Token);
        Assert.Equal(1, cluster.Coordinator.Registrations);
        Assert.Equal(generation, ((ISessionGenerationProvider)client).SessionGeneration);
        Assert.Equal(operationId, cluster.Writes.Last().RequestId);
        Assert.Equal(2, cluster.Syncs.Count);
        Assert.All(cluster.Writes.Concat(cluster.Syncs), request => Assert.Equal(original.ClientId, request.ClientId));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task given_a_stale_client_refusal_when_the_bind_is_refused_should_fail_the_call_and_replace_the_session(
        bool send)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        // A partition read waits until the primary link has bound, so OnBind sees only binds after the refusal.
        await client.GetOffsetAsync(Consumer.New(3), Stream, Topic, 0, cluster.Token);
        var writes = AnswerWrites(cluster, send, request => Reply(request.Operation, [], VsrError.STALE_CLIENT));
        var endedBinds = new ConcurrentQueue<MockRequest>();
        cluster.OnBind = request =>
        {
            if (!writes.TryPeek(out var first) || first.ClientId != request.ClientId)
            {
                return Answer(request);
            }
            endedBinds.Enqueue(request);
            return Reply(request.Operation, [], VsrError.UNAUTHENTICATED);
        };

        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
            WriteAsync(client, send, cluster.Token));

        Assert.Equal(VsrError.STALE_CLIENT, error.StatusCode);
        Assert.False(error.Committed);
        var refused = Assert.Single(writes);
        await Assert.ThrowsAsync<VsrOperationNotRetainedException>(() =>
            client.ResolveOperationAsync(refused.RequestId, TimeSpan.FromSeconds(1), cluster.Token));
        await UntilSessionReplacedAsync(cluster, client);
        Assert.Single(endedBinds);
        await WriteAsync(client, send, cluster.Token);
        Assert.NotEqual(refused.ClientId, writes.Last().ClientId);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task given_a_committed_stale_client_result_to_a_written_mutation_should_stay_definitive_and_replace_the_session(
        bool metadata, bool raw)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var attempts = new ConcurrentQueue<MockRequest>();
        cluster.OnMetadata = cluster.OnWrite = request =>
        {
            attempts.Enqueue(request);
            return Result(request, attempts.Count == 1 ? VsrError.STALE_CLIENT : 0);
        };

        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(MutateAsync);

        Assert.Equal(VsrError.STALE_CLIENT, error.StatusCode);
        Assert.True(error.Committed);
        var ended = Assert.Single(attempts);
        await UntilSessionReplacedAsync(cluster, client);
        await MutateAsync();
        Assert.NotEqual(ended.ClientId, attempts.Last().ClientId);

        Task MutateAsync() => (metadata, raw) switch
        {
            (true, false) => client.DeleteStreamAsync(Stream, cluster.Token),
            (true, true) => client.SendBinaryRequestAsync(CommandCodes.DELETE_STREAM_CODE,
                TcpMessageStreamHelpers.GetBytesFromIdentifier(Stream), cluster.Token),
            (false, false) => StoreAsync(client, cluster.Token),
            (false, true) => client.SendBinaryRequestAsync(CommandCodes.STORE_CONSUMER_OFFSET_CODE,
                TcpContracts.UpdateOffset(Stream, Topic, Consumer.New(3), 10, 0), cluster.Token)
        };
    }

    [Fact]
    public async Task given_an_uncertain_write_when_its_replay_proves_a_committed_stale_client_result_should_keep_it_and_replace_the_session()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var operationId = await RetainWriteAsync(cluster, client);
        var original = Assert.Single(cluster.Writes);
        cluster.OnWrite = request => Result(request, request.RequestId == operationId ? VsrError.STALE_CLIENT : 0);

        var rejection = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
            client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(5), cluster.Token));

        Assert.Equal(VsrError.STALE_CLIENT, rejection.StatusCode);
        Assert.True(rejection.Committed);
        await UntilSessionReplacedAsync(cluster, client);
        Assert.Same(rejection, await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
            client.ResolveOperationAsync(operationId, TimeSpan.FromSeconds(1), cluster.Token)));
        Assert.Equal(2, cluster.Writes.Count);
        await StoreAsync(client, cluster.Token);
        Assert.NotEqual(original.ClientId, cluster.Writes.Last().ClientId);
    }

    [Fact]
    public async Task given_a_replaced_replica_endpoint_when_roster_refreshes_should_close_the_old_link_and_bind_once()
    {
        using var cluster = new RecoveryCluster();
        using var replacement = new MockNode();
        var replacementWrites = 0;
        replacement.Serve(request =>
        {
            if (request.Operation == (byte)VsrOperation.StoreConsumerOffset)
            {
                Interlocked.Increment(ref replacementWrites);
            }
            return cluster.Handle(request);
        });
        using var client = await cluster.ConnectAsync();
        await StoreAsync(client, cluster.Token);
        var original = Assert.Single(cluster.Writes);
        var generation = ((ISessionGenerationProvider)client).SessionGeneration;
        cluster.PrimaryEndpoint = replacement.Port;
        await client.GetClusterMetadataAsync(cluster.Token);
        await cluster.UntilAsync(() => replacement.Requests(CommandCodes.BIND_SESSION_CODE) == 1
            && cluster.Primary.ActiveConnections == 0);
        await StoreAsync(client, cluster.Token);
        Assert.Equal(1, replacementWrites);
        Assert.Equal(1, replacement.Connections);
        Assert.Equal(0, replacement.Registrations);
        Assert.Equal(original.ClientId, cluster.Writes.Last().ClientId);
        Assert.Equal(generation, ((ISessionGenerationProvider)client).SessionGeneration);
        client.Dispose();
        await cluster.UntilAsync(() => cluster.Coordinator.ActiveConnections == 0 && replacement.ActiveConnections == 0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task given_a_proved_lifecycle_busy_reply_when_uncertainty_differs_should_retry_only_the_initial_call(bool uncertain)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        if (uncertain)
        {
            var id = await RetainWriteAsync(cluster, client);
            cluster.OnWrite = request => Result(request, VsrError.LIFECYCLE_BUSY);
            var rejection = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
                client.ResolveOperationAsync(id, TimeSpan.FromSeconds(2), cluster.Token));
            Assert.Equal(VsrError.LIFECYCLE_BUSY, rejection.StatusCode);
            Assert.True(rejection.Committed);
            Assert.Equal(id, cluster.Writes.Last().RequestId);
            Assert.Same(rejection, await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
                client.ResolveOperationAsync(id, TimeSpan.FromSeconds(2), cluster.Token)));
            cluster.OnWrite = request => Result(request);
            await StoreAsync(client, cluster.Token);
            Assert.True(cluster.Writes.Last().RequestId > id);
        }
        else
        {
            cluster.OnWrite = request => Result(request, cluster.Writes.Count == 1 ? VsrError.LIFECYCLE_BUSY : 0);
            await StoreAsync(client, cluster.Token);
            Assert.Equal(2, cluster.Writes.Count);
            var original = cluster.Writes.First();
            var retried = cluster.Writes.Last();
            Assert.True(retried.RequestId > original.RequestId);
            Assert.Equal(original.ClientId, retried.ClientId);
            Assert.Equal(original.Body, retried.Body);
        }
    }

    [Theory]
    [InlineData(ZeroCommittedOperation, false)]
    [InlineData(ZeroCommittedOperation, true)]
    [InlineData(VsrHeader.REPLY_CLIENT_OFFSET, false)]
    [InlineData(VsrHeader.REPLY_CHECKSUM_OFFSET, false)]
    [InlineData(VsrHeader.REPLY_INCARNATION_OFFSET, false)]
    [InlineData(VsrHeader.REPLY_OP_OFFSET, false)]
    [InlineData(VsrHeader.REPLY_COMMIT_OFFSET, false)]
    [InlineData(VsrHeader.REPLY_CLIENT_OFFSET, true)]
    [InlineData(VsrHeader.REPLY_CHECKSUM_OFFSET, true)]
    [InlineData(VsrHeader.REPLY_INCARNATION_OFFSET, true)]
    [InlineData(VsrHeader.REPLY_OP_OFFSET, true)]
    [InlineData(VsrHeader.REPLY_COMMIT_OFFSET, true)]
    public async Task given_an_uncertain_write_when_a_receipt_field_mismatches_should_keep_the_lane_retained(
        int offset, bool rejection)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        var id = await RetainWriteAsync(cluster, client);
        cluster.OnWrite = request => Result(request, rejection ? VsrError.UNAUTHENTICATED : 0);
        cluster.BeforeReply = (request, reply) =>
        {
            if (request.Operation == (byte)VsrOperation.StoreConsumerOffset)
            {
                if (offset == ZeroCommittedOperation)
                {
                    BinaryPrimitives.WriteUInt64LittleEndian(reply.AsSpan(VsrHeader.REPLY_OP_OFFSET), 0);
                    BinaryPrimitives.WriteUInt64LittleEndian(reply.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET), 0);
                }
                else
                {
                    reply[offset] ^= 2;
                }
            }
        };
        var error = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() =>
            client.ResolveOperationAsync(id, TimeSpan.FromSeconds(2), cluster.Token));
        Assert.Equal(id, error.OperationId);
        var invalid = Assert.IsType<IggyInvalidStatusCodeException>(error.InnerException);
        Assert.False(invalid.FromServer);
        Assert.False(invalid.Committed);
        var blocked = await Assert.ThrowsAsync<VsrLaneBlockedException>(() => StoreAsync(client, cluster.Token));
        Assert.Equal(id, blocked.OperationId);
        Assert.Equal(1, cluster.Coordinator.Registrations);
        cluster.BeforeReply = null;
        cluster.OnWrite = request => Result(request);
        await client.ResolveOperationAsync(id, TimeSpan.FromSeconds(2), cluster.Token);
        await StoreAsync(client, cluster.Token);
    }

    [Fact]
    public async Task given_invalid_register_credentials_when_evicted_should_surface_the_rejection_and_allow_a_new_login()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        cluster.RejectRegister = true;
        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
            client.LoginUserAsync("user", "invalid", cluster.Token));
        Assert.Equal(VsrError.INVALID_CREDENTIALS, error.StatusCode);
        cluster.RejectRegister = false;
        await client.LoginUserAsync("user", "secret", cluster.Token);
        await StoreAsync(client, cluster.Token);
        Assert.Single(cluster.Writes);
    }

    [Theory]
    [InlineData(true, false, 0, "user", "rotated")]
    [InlineData(true, true, 0, "user", "rotated")]
    [InlineData(false, true, 0, "renamed", "secret")]
    [InlineData(true, true, VsrError.INVALID_CREDENTIALS, "user", "secret")]
    public async Task given_a_credential_change_when_the_session_recovers_should_sign_in_with_the_committed_credentials(
        bool changePassword, bool resolve, int status, string username, string password)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(heartbeat: TimeSpan.FromMilliseconds(25));
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(cluster.Token);
        if (resolve)
        {
            cluster.OnMetadata = request =>
            {
                cancellation.Cancel();
                return Reply(request.Operation, [], VsrError.TRANSIENT_NOT_COMMITTED);
            };
        }
        var change = changePassword
            ? client.ChangePasswordAsync(Identifier.String("user"), "secret", "rotated", cancellation.Token)
            : client.UpdateUserAsync(Identifier.String("user"), new UserUpdate { Username = "renamed" }, cancellation.Token);
        if (resolve)
        {
            var uncertain = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => change);
            cluster.OnMetadata = request => Result(request, status);
            change = client.ResolveOperationAsync(Assert.IsType<ulong>(uncertain.OperationId), TimeSpan.FromSeconds(5),
                cluster.Token);
        }
        if (status == 0)
        {
            await change;
        }
        else
        {
            Assert.True((await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => change)).Committed);
        }
        var registrations = new ConcurrentQueue<MockRequest>();
        cluster.BeforeReply = (request, _) =>
        {
            if (request.Operation == (byte)VsrOperation.Register)
            {
                registrations.Enqueue(request);
            }
        };

        cluster.PingEviction = EvictionReason.SessionError;
        await cluster.UntilAsync(() => !registrations.IsEmpty);

        var registration = Assert.Single(registrations);
        Assert.Equal(LoginRegister.Serialize(username, password, LoginRegister.ReadBindSecret(registration.Body)),
            registration.Body);
    }

    /// <summary>
    ///     Every update commits under the resolved operation of its scope. Only a committed username change of the
    ///     signed-in user moves the credentials recovery signs in with. A rejected rename, a rename of another
    ///     user and a stream or topic rename all keep them.
    /// </summary>
    [Theory]
    [InlineData("self", 0, "renamed")]
    [InlineData("self", VsrError.UNAUTHORIZED, "user")]
    [InlineData("other", 0, "user")]
    [InlineData("stream", 0, "user")]
    [InlineData("topic", 0, "user")]
    public async Task given_logged_in_user_rename_when_reconnecting_should_keep_new_username(string target,
        int status, string username)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(heartbeat: TimeSpan.FromMilliseconds(25));
        var resolved = target switch
        {
            "stream" => VsrOperation.UpdateStreamResolved,
            "topic" => VsrOperation.UpdateTopicResolved,
            _ => VsrOperation.UpdateUserResolved
        };
        var updates = new ConcurrentQueue<MockRequest>();
        cluster.OnMetadata = request =>
        {
            updates.Enqueue(request);
            var reply = Result(request, status);
            reply[REPLY_OPERATION_OFFSET] = (byte)resolved;
            return reply;
        };
        var update = target switch
        {
            "self" => client.UpdateUserAsync(Identifier.String("user"), new UserUpdate { Username = "renamed" },
                cluster.Token),
            "other" => client.UpdateUserAsync(Identifier.String("someone"), new UserUpdate { Username = "renamed" },
                cluster.Token),
            "stream" => client.UpdateStreamAsync(Stream, new StreamUpdate { Name = "renamed" }, cluster.Token),
            _ => client.UpdateTopicAsync(Stream, Topic, new TopicUpdate { Name = "renamed" }, cluster.Token)
        };
        if (status == 0)
        {
            await update;
        }
        else
        {
            Assert.True((await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => update)).Committed);
        }

        Assert.Equal((byte)VsrOperation.UpdateResource, Assert.Single(updates).Operation);
        var registrations = new ConcurrentQueue<MockRequest>();
        cluster.BeforeReply = (request, _) =>
        {
            if (request.Operation == (byte)VsrOperation.Register)
            {
                registrations.Enqueue(request);
            }
        };

        cluster.PingEviction = EvictionReason.SessionError;
        await cluster.UntilAsync(() => !registrations.IsEmpty);

        var registration = Assert.Single(registrations);
        Assert.Equal(LoginRegister.Serialize(username, "secret", LoginRegister.ReadBindSecret(registration.Body)),
            registration.Body);
    }

    [Fact]
    public async Task given_mutated_raw_credentials_when_the_session_recovers_should_use_the_submitted_password()
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync(heartbeat: TimeSpan.FromMilliseconds(25));
        var payload = TcpContracts.ChangePassword(Identifier.String("user"), "secret", "rotated");
        var replacement = TcpContracts.ChangePassword(Identifier.String("user"), "secret", "changed");
        var submitted = payload.ToArray();
        cluster.OnMetadata = request =>
        {
            Assert.Equal(submitted, request.Body);
            replacement.CopyTo(payload, 0);
            return Result(request);
        };

        _ = await client.SendBinaryRequestAsync(CommandCodes.CHANGE_PASSWORD_CODE, payload, cluster.Token);
        var registrations = new ConcurrentQueue<MockRequest>();
        cluster.BeforeReply = (request, _) =>
        {
            if (request.Operation == (byte)VsrOperation.Register)
            {
                registrations.Enqueue(request);
            }
        };
        cluster.PingEviction = EvictionReason.SessionError;
        await cluster.UntilAsync(() => !registrations.IsEmpty);

        var registration = Assert.Single(registrations);
        Assert.Equal(LoginRegister.Serialize("user", "rotated", LoginRegister.ReadBindSecret(registration.Body)), registration.Body);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task given_a_selected_partition_when_not_found_should_reselect_once_only_before_uncertainty(
        bool messageKey, bool uncertain)
    {
        // Only a miss from the metadata primary is final, so the roster names the partition primary the leader.
        using var cluster = new RecoveryCluster { PrimaryLeads = true };
        cluster.PartitionCount = 1;
        cluster.OnSend = request =>
        {
            if (uncertain && cluster.Sends.Count == 1)
            {
                return Reply(request.Operation, [], VsrError.TRANSIENT_NOT_COMMITTED);
            }
            cluster.PartitionCount = 2;
            return cluster.Sends.Count == (uncertain ? 2 : 1)
                ? Reply(request.Operation, [], VsrError.PARTITION_NOT_FOUND) : Reply(request.Operation, new byte[4]);
        };
        using var client = await cluster.ConnectAsync();
        var partitioning = messageKey ? Partitioning.EntityIdString("key") : Partitioning.None();
        var message = new Message(Guid.NewGuid(), "payload"u8.ToArray());
        var send = client.SendMessagesAsync(Stream, Topic, partitioning, message, cluster.Token);
        if (uncertain)
        {
            var error = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => send);
            var attempts = cluster.Sends.ToArray();
            Assert.Equal(2, attempts.Length);
            Assert.Equal(attempts[0].RequestId, attempts[1].RequestId);
            Assert.Equal(attempts[0].Body, attempts[1].Body);
            Assert.Equal(2, cluster.RouteLookups);
            await client.AbandonOperationAsync(Assert.IsType<ulong>(error.OperationId));
        }
        else
        {
            await send;
            var attempts = cluster.Sends.ToArray();
            Assert.Equal(2, attempts.Length);
            Assert.True(attempts[1].RequestId > attempts[0].RequestId);
            Assert.True(cluster.RouteLookups >= 2);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task given_a_keyed_send_when_topic_recreated_with_different_partition_count_should_route_both_sends_to_new_partition(
        bool cachedRoute)
    {
        using var cluster = new RecoveryCluster { PrimaryLeads = true };
        cluster.PartitionCount = 4;
        var incarnation = 17ul;
        var sentPartitions = new ConcurrentQueue<uint>();
        cluster.OnPrimary = request =>
        {
            if (request.Code == CommandCodes.GET_PARTITION_ROUTE_CODE)
            {
                return RouteReply(request, new PartitionContext(Volatile.Read(ref incarnation), 0,
                    Volatile.Read(ref incarnation)), 1, cluster.PartitionCount);
            }
            return null;
        };
        cluster.OnSend = request =>
        {
            if (request.Context.Incarnation != Volatile.Read(ref incarnation))
            {
                return Reply(request.Operation, [], VsrError.HISTORY_UNAVAILABLE);
            }
            // Payload layout: [4B metadataLength][streamId][topicId][partitioning kind(1B), len(1B), value(4B)].
            var body = request.Body;
            var offset = 4 + 2 + body[5];
            offset += 2 + body[offset + 1];
            var partitionId = BinaryPrimitives.ReadUInt32LittleEndian(body.AsSpan(offset + 2, 4));
            sentPartitions.Enqueue(partitionId);
            return Reply(request.Operation, new byte[4]);
        };

        using var client = await cluster.ConnectAsync();
        // Pick a key whose xxHash32 % 4 != xxHash32 % 3.
        var key = Partitioning.EntityIdString("key-0");
        uint expectedOld = 0, expectedNew = 0;
        for (var i = 0; i < 100; i++)
        {
            var candidate = Partitioning.EntityIdString($"key-{i}");
            expectedOld = System.IO.Hashing.XxHash32.HashToUInt32(candidate.Value) % 4u;
            expectedNew = System.IO.Hashing.XxHash32.HashToUInt32(candidate.Value) % 3u;
            if (expectedOld != expectedNew && expectedOld is 1 or 2)
            {
                key = candidate;
                break;
            }
        }
        Assert.NotEqual(expectedOld, expectedNew);

        var first = cachedRoute ? key : Partitioning.PartitionId(0);
        await client.SendMessagesAsync(Stream, Topic, first, new Message(Guid.NewGuid(), "a"u8.ToArray()), cluster.Token);
        Assert.Equal([cachedRoute ? expectedOld : 0u], sentPartitions.ToArray());

        // Recreate topic with 3 partitions and new incarnation.
        Volatile.Write(ref incarnation, 25ul);
        cluster.PartitionCount = 3;

        await client.SendMessagesAsync(Stream, Topic, key, new Message(Guid.NewGuid(), "b"u8.ToArray()), cluster.Token);
        await client.SendMessagesAsync(Stream, Topic, key, new Message(Guid.NewGuid(), "c"u8.ToArray()), cluster.Token);

        Assert.Equal([cachedRoute ? expectedOld : 0u, expectedNew, expectedNew], sentPartitions.ToArray());
    }

    [Fact]
    public async Task given_a_keyed_send_when_client_disposed_should_fail_immediately_with_object_disposed()
    {
        var token = TestContext.Current.CancellationToken;
        using var node = new MockNode();
        var routeParked = Signal();
        node.Serve(request =>
        {
            if (request.Code == CommandCodes.GET_PARTITION_ROUTE_CODE)
            {
                routeParked.TrySetResult();
                return null;
            }
            return request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request);
        });

        var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp,
            ReconnectionSettings = new ReconnectionSettings { Enabled = true, MaxRetries = 0 }
        }, NullLoggerFactory.Instance);
        await client.ConnectAsync(token);
        await client.LoginUserAsync("user", "secret", token);

        var sendTask = client.SendMessagesAsync(Stream, Topic, Partitioning.EntityIdString("k"),
            new Message(Guid.NewGuid(), "payload"u8.ToArray()), token);
        await routeParked.Task.WaitAsync(TimeSpan.FromSeconds(5), token);

        client.Dispose();
        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            sendTask.WaitAsync(TimeSpan.FromSeconds(2), token));
    }

    [Fact]
    public async Task given_an_explicit_partition_when_not_found_should_return_the_original_error_without_reselection()
    {
        // Only a miss from the metadata primary is final, so the roster names the partition primary the leader.
        using var cluster = new RecoveryCluster { PrimaryLeads = true };
        cluster.OnSend = request => Reply(request.Operation, [], VsrError.PARTITION_NOT_FOUND);
        using var client = await cluster.ConnectAsync();
        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => client.SendMessagesAsync(
            Stream, Topic, Partitioning.PartitionId(0), new Message(Guid.NewGuid(), "payload"u8.ToArray()), cluster.Token));
        Assert.Equal(VsrError.PARTITION_NOT_FOUND, error.StatusCode);
        Assert.Single(cluster.Sends);
        Assert.Equal(1, cluster.RouteLookups);
    }

    [Theory]
    [InlineData(VsrError.STREAM_ID_NOT_FOUND)]
    [InlineData(VsrError.STREAM_NAME_NOT_FOUND)]
    [InlineData(VsrError.TOPIC_ID_NOT_FOUND)]
    [InlineData(VsrError.TOPIC_NAME_NOT_FOUND)]
    [InlineData(VsrError.PARTITION_NOT_FOUND)]
    public async Task given_a_backup_namespace_miss_when_sending_should_resend_after_a_lookup_at_the_metadata_primary(
        int status)
    {
        using var cluster = new RecoveryCluster();
        cluster.OnSend = request => cluster.Sends.Count == 1
            ? Reply(request.Operation, [], (uint)status) : Reply(request.Operation, new byte[4]);
        using var client = await cluster.ConnectAsync();

        await client.SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(0),
            new Message(Guid.NewGuid(), "payload"u8.ToArray()), cluster.Token);

        var attempts = cluster.Sends.ToArray();
        Assert.Equal(2, attempts.Length);
        Assert.Equal(attempts[0].RequestId, attempts[1].RequestId);
        Assert.Equal(2, cluster.Coordinator.Requests(CommandCodes.GET_PARTITION_ROUTE_CODE));
        Assert.Equal(0, cluster.Primary.Requests(CommandCodes.GET_PARTITION_ROUTE_CODE));
    }

    [Fact]
    public async Task given_a_backup_namespace_miss_when_storing_an_offset_should_resend_after_a_lookup_at_the_metadata_primary()
    {
        using var cluster = new RecoveryCluster();
        cluster.OnWrite = request => cluster.Writes.Count == 1
            ? Reply(request.Operation, [], VsrError.TOPIC_ID_NOT_FOUND) : Result(request);
        using var client = await cluster.ConnectAsync();

        await StoreAsync(client, cluster.Token);

        var attempts = cluster.Writes.ToArray();
        Assert.Equal(2, attempts.Length);
        Assert.Equal(attempts[0].RequestId, attempts[1].RequestId);
        Assert.Equal(2, cluster.Coordinator.Requests(CommandCodes.GET_PARTITION_ROUTE_CODE));
        Assert.Equal(0, cluster.Primary.Requests(CommandCodes.GET_PARTITION_ROUTE_CODE));
    }

    [Fact]
    public async Task given_an_uncertain_send_when_a_backup_misses_the_namespace_should_resend_until_it_settles()
    {
        using var cluster = new RecoveryCluster();
        cluster.OnSend = request => cluster.Sends.Count switch
        {
            1 => Reply(request.Operation, [], VsrError.TRANSIENT_NOT_COMMITTED),
            2 => Reply(request.Operation, [], VsrError.STREAM_ID_NOT_FOUND),
            _ => Reply(request.Operation, new byte[4])
        };
        using var client = await cluster.ConnectAsync();

        await client.SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(0),
            new Message(Guid.NewGuid(), "payload"u8.ToArray()), cluster.Token);

        var attempts = cluster.Sends.ToArray();
        Assert.Equal(3, attempts.Length);
        Assert.All(attempts, attempt => Assert.Equal(attempts[0].RequestId, attempt.RequestId));
    }

    [Fact]
    public async Task given_an_uncertain_send_when_the_primary_is_below_its_free_space_reserve_should_resend_until_it_settles()
    {
        using var cluster = new RecoveryCluster();
        cluster.OnSend = request => cluster.Sends.Count switch
        {
            1 => Reply(request.Operation, [], VsrError.TRANSIENT_NOT_COMMITTED),
            2 => Reply(request.Operation, [], VsrError.FREE_SPACE_RESERVE_REACHED),
            _ => Reply(request.Operation, new byte[4])
        };
        using var client = await cluster.ConnectAsync();

        await client.SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(0),
            new Message(Guid.NewGuid(), "payload"u8.ToArray()), cluster.Token);

        var attempts = cluster.Sends.ToArray();
        Assert.Equal(3, attempts.Length);
        Assert.All(attempts, attempt => Assert.Equal(attempts[0].RequestId, attempt.RequestId));
    }

    [Fact]
    public async Task given_a_primary_below_its_free_space_reserve_when_sending_should_resend_the_request_on_the_same_route()
    {
        using var cluster = new RecoveryCluster();
        cluster.OnSend = request => cluster.Sends.Count <= 2
            ? Reply(request.Operation, [], VsrError.FREE_SPACE_RESERVE_REACHED) : Reply(request.Operation, new byte[4]);
        using var client = await cluster.ConnectAsync();

        await client.SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(0),
            new Message(Guid.NewGuid(), "payload"u8.ToArray()), cluster.Token);

        var attempts = cluster.Sends.ToArray();
        Assert.Equal(3, attempts.Length);
        Assert.All(attempts, attempt => Assert.Equal(attempts[0].RequestId, attempt.RequestId));
        Assert.Equal(1, cluster.RouteLookups);
    }

    [Fact]
    public async Task given_a_primary_below_its_free_space_reserve_until_the_deadline_when_sending_should_report_the_refusal()
    {
        const int DeadlineMs = 1_000;
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        // A public send gives the body that the call with the earlier deadline sends.
        await client.SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(0),
            new Message(Guid.NewGuid(), "payload"u8.ToArray()), cluster.Token);
        var send = Assert.Single(cluster.Sends).Body;
        var lookups = cluster.RouteLookups;
        cluster.OnSend = request => Reply(request.Operation, [], VsrError.FREE_SPACE_RESERVE_REACHED);
        // The pause after the second refusal ends past the deadline, so the call ends between two attempts and never
        // while a send waits for its answer.
        var pauses = 0;
        client.RefusalPauseHook = _ => ++pauses == 1 ? TimeSpan.Zero : TimeSpan.FromHours(1);

        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => SendWithinAsync(client,
            CommandCodes.SEND_MESSAGES_CODE, send, TimeSpan.FromMilliseconds(DeadlineMs), cluster.Token));

        Assert.Equal(VsrError.FREE_SPACE_RESERVE_REACHED, error.StatusCode);
        Assert.True(error.FromServer);
        // The public send and the two attempts of the call.
        Assert.Equal(3, cluster.Sends.Count);
        Assert.Equal(lookups, cluster.RouteLookups);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task given_a_partition_write_answered_not_committed_when_its_replay_commits_should_succeed_with_the_same_request(
        bool send)
    {
        using var cluster = new RecoveryCluster();
        var attempts = AnswerPartitionWrites(cluster, send, (request, count) => count == 1
            ? Reply(request.Operation, [], VsrError.TRANSIENT_NOT_COMMITTED) : Result(request));
        using var client = await cluster.ConnectAsync();

        await PartitionWriteAsync(client, send, cluster.Token);

        var sent = attempts.ToArray();
        Assert.Equal(2, sent.Length);
        Assert.Equal(sent[0].ClientId, sent[1].ClientId);
        Assert.Equal(sent[0].RequestId, sent[1].RequestId);
        Assert.Equal(sent[0].Body, sent[1].Body);
        Assert.Equal(0, client.Mutations.OperationCount);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task given_a_partition_write_answered_not_committed_until_the_deadline_should_end_uncertain(bool send)
    {
        const int DeadlineMs = 2_000;
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        // A public write gives the body that the call with the earlier deadline sends.
        await PartitionWriteAsync(client, send, cluster.Token);
        var attempts = AnswerPartitionWrites(cluster, send,
            (request, _) => Reply(request.Operation, [], VsrError.TRANSIENT_NOT_COMMITTED));
        var body = Assert.Single(attempts).Body;

        var error = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => SendWithinAsync(client,
            send ? CommandCodes.SEND_MESSAGES_CODE : CommandCodes.STORE_CONSUMER_OFFSET_CODE, body,
            TimeSpan.FromMilliseconds(DeadlineMs), cluster.Token));

        var operationId = Assert.IsType<ulong>(error.OperationId);
        var replays = attempts.Skip(1).ToArray();
        Assert.True(replays.Length > 1);
        Assert.All(replays, replay => Assert.Equal(operationId, replay.RequestId));
        Assert.True(client.RetainsOperation(operationId));
    }

    [Fact]
    public async Task given_a_backup_namespace_miss_when_polling_should_poll_again_after_a_lookup_at_the_metadata_primary()
    {
        using var cluster = new RecoveryCluster();
        var poll = cluster.OnPoll;
        cluster.OnPoll = request => cluster.Polls.Count == 1
            ? Reply(request.Operation, [], VsrError.TOPIC_ID_NOT_FOUND) : poll(request);
        using var client = await cluster.ConnectAsync();

        await PollAsync(client, cluster.Token);

        Assert.Equal(2, cluster.Polls.Count);
        Assert.Equal(2, cluster.Coordinator.Requests(CommandCodes.GET_PARTITION_ROUTE_CODE));
        Assert.Equal(0, cluster.Primary.Requests(CommandCodes.GET_PARTITION_ROUTE_CODE));
    }

    [Fact]
    public async Task given_a_backup_namespace_miss_until_the_deadline_when_polling_should_report_not_accepted()
    {
        const int DeadlineMs = 1_000;
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        // A public poll gives the body that the call with the earlier deadline sends.
        await PollAsync(client, cluster.Token);
        var poll = Assert.Single(cluster.Polls).Body;
        cluster.OnPoll = request => Reply(request.Operation, [], VsrError.TOPIC_ID_NOT_FOUND);

        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => SendWithinAsync(client,
            CommandCodes.POLL_MESSAGES_CODE, poll, TimeSpan.FromMilliseconds(DeadlineMs), cluster.Token));

        Assert.Equal(VsrError.TRANSIENT_NOT_ACCEPTED, error.StatusCode);
        Assert.True(cluster.Polls.Count > 2);
        Assert.Equal(0, cluster.Primary.Requests(CommandCodes.GET_PARTITION_ROUTE_CODE));
    }

    [Fact]
    public async Task given_not_primary_until_the_deadline_when_polling_should_report_not_accepted()
    {
        const int DeadlineMs = 1_000;
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        // A public poll gives the body that the call with the earlier deadline sends.
        await PollAsync(client, cluster.Token);
        var poll = Assert.Single(cluster.Polls).Body;
        cluster.OnPoll = request => Reply(request.Operation, [], VsrError.NOT_PRIMARY);

        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => SendWithinAsync(client,
            CommandCodes.POLL_MESSAGES_CODE, poll, TimeSpan.FromMilliseconds(DeadlineMs), cluster.Token));

        Assert.Equal(VsrError.TRANSIENT_NOT_ACCEPTED, error.StatusCode);
        Assert.True(error.FromServer);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task given_a_believed_metadata_primary_without_a_link_when_the_elected_one_misses_the_namespace_should_fail_with_that_miss(
        bool cached)
    {
        using var cluster = new RecoveryCluster();
        using var client = await cluster.ConnectAsync();
        // The send binds the link of the partition primary and caches the route of its partition only.
        await client.SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(cached ? 0u : 1u),
            new Message(Guid.NewGuid(), "payload"u8.ToArray()), cluster.Token);
        cluster.Coordinator.Kill();
        cluster.PrimaryLeads = true;
        cluster.OnRoute = request => Reply(request.Operation, [], VsrError.TOPIC_ID_NOT_FOUND);
        cluster.OnSend = request => Reply(request.Operation, [], VsrError.TOPIC_ID_NOT_FOUND);

        var error = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => client.SendMessagesAsync(Stream,
            Topic, Partitioning.PartitionId(0), new Message(Guid.NewGuid(), "payload"u8.ToArray()), cluster.Token));

        Assert.Equal(VsrError.TOPIC_ID_NOT_FOUND, error.StatusCode);
        Assert.Equal(cached ? 2 : 1, cluster.Sends.Count);
    }

    private static Task StoreAsync(TcpMessageStream client, CancellationToken token, uint partition = 0) =>
        client.StoreOffsetAsync(Consumer.New(3), Stream, Topic, 10, partition, token);

    private static Task PollAsync(TcpMessageStream client, CancellationToken token) =>
        client.PollMessagesAsync(Stream, Topic, 0, Consumer.New(3), PollingStrategy.Offset(0), 10, false, token);

    // The public calls run until the fixed 30 s call deadline. The entry point under them takes an earlier one.
    private static async Task SendWithinAsync(TcpMessageStream client, int code, byte[] body, TimeSpan budget,
        CancellationToken token)
    {
        using var reply = await client.SendWithResponseAsync(code, body, token,
            deadline: Environment.TickCount64 + (long)budget.TotalMilliseconds);
    }

    private static async Task<ulong> RetainWriteAsync(RecoveryCluster cluster, TcpMessageStream client)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(cluster.Token);
        cluster.OnWrite = request =>
        {
            cancellation.Cancel();
            return Reply(request.Operation, [], VsrError.TRANSIENT_NOT_COMMITTED);
        };
        var error = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => StoreAsync(client, cancellation.Token));
        cluster.OnWrite = request => Result(request);
        // The reply to the canceled write can still be on its way, and it would answer a replay, which reuses the
        // request id. This read takes the same link, where replies keep their order, so it returns after that reply.
        await client.GetOffsetAsync(Consumer.New(3), Stream, Topic, 0, cluster.Token);
        return Assert.IsType<ulong>(error.OperationId);
    }

    private static byte[] Result(MockRequest request, int status = 0, byte marker = VsrHeader.COMMITTED_RESULT_MARKER)
    {
        var body = new byte[status == 0 ? 4 : 12];
        if (status != 0)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(body, 1);
            BinaryPrimitives.WriteUInt32LittleEndian(body.AsSpan(8), (uint)status);
        }
        var reply = Reply(request.Operation, body);
        reply[VsrHeader.REPLY_COMMITTED_OFFSET] = marker;
        return reply;
    }

    private static byte[] Eviction(EvictionReason reason)
    {
        var eviction = new byte[VsrHeader.HEADER_SIZE];
        BinaryPrimitives.WriteUInt32LittleEndian(eviction.AsSpan(SIZE_OFFSET), VsrHeader.HEADER_SIZE);
        eviction[COMMAND_OFFSET] = COMMAND_EVICTION;
        eviction[EVICTION_REASON_OFFSET] = (byte)reason;
        return eviction;
    }

    private static Task WriteAsync(TcpMessageStream client, bool send, CancellationToken token) => send
        ? client.SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(0),
            new Message(Guid.NewGuid(), "payload"u8.ToArray()), token)
        : client.CreateStreamAsync("created", token: token);

    private static Task PartitionWriteAsync(TcpMessageStream client, bool send, CancellationToken token) => send
        ? WriteAsync(client, send: true, token)
        : StoreAsync(client, token);

    /// <summary>
    ///     Answers every SendMessages, or every StoreConsumerOffset, with <paramref name="answer" />, which also takes
    ///     how many of them the cluster recorded so far, and returns those records.
    /// </summary>
    private static ConcurrentQueue<MockRequest> AnswerPartitionWrites(RecoveryCluster cluster, bool send,
        Func<MockRequest, int, byte[]> answer)
    {
        var attempts = send ? cluster.Sends : cluster.Writes;
        Func<MockRequest, byte[]> handler = request => answer(request, attempts.Count);
        if (send)
        {
            cluster.OnSend = handler;
        }
        else
        {
            cluster.OnWrite = handler;
        }
        return attempts;
    }

    /// <summary>
    ///     Answers the first SendMessages, or the first CreateStream, with <paramref name="first" /> and every later
    ///     one with a proved success, and records them.
    /// </summary>
    private static ConcurrentQueue<MockRequest> AnswerWrites(RecoveryCluster cluster, bool send,
        Func<MockRequest, byte[]> first)
    {
        var writes = new ConcurrentQueue<MockRequest>();
        if (send)
        {
            cluster.OnSend = request => Answer(request, () => Reply(request.Operation, new byte[4]));
        }
        else
        {
            var metadata = cluster.OnMetadata;
            cluster.OnMetadata = request => request.Operation == (byte)VsrOperation.CreateStream
                ? Answer(request, () => Reply(request.Operation,
                    [.. new byte[4], .. BinaryFactory.CreateStreamPayload(1, 0, "created", 0, 0, 0)]))
                : metadata(request);
        }
        return writes;

        byte[] Answer(MockRequest request, Func<byte[]> proved)
        {
            writes.Enqueue(request);
            return writes.Count == 1 ? first(request) : proved();
        }
    }

    private static int Binds(RecoveryCluster cluster) => cluster.Coordinator.Requests(CommandCodes.BIND_SESSION_CODE)
        + cluster.Primary.Requests(CommandCodes.BIND_SESSION_CODE);

    // The mock counts a register when it arrives, before the client binds the new session from the reply.
    private static Task UntilSessionReplacedAsync(RecoveryCluster cluster, TcpMessageStream client)
    {
        var session = (ConsensusSession)typeof(TcpMessageStream)
            .GetField("_consensusSession", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;
        return cluster.UntilAsync(() => cluster.Coordinator.Registrations == 2 && session.IsBound);
    }

    private sealed class RecoveryCluster : IDisposable
    {
        private readonly MockNode _coordinator = new();
        private readonly MockNode _primary = new();
        internal MockNode Coordinator => _coordinator;
        internal MockNode Primary => _primary;
        internal int RouteLookups => _coordinator.Requests(CommandCodes.GET_PARTITION_ROUTE_CODE)
            + _primary.Requests(CommandCodes.GET_PARTITION_ROUTE_CODE);
        internal volatile bool PrimaryLeads;
        internal ushort PrimaryEndpoint;
        internal EvictionReason? PingEviction;
        /// <summary>
        ///     Evicts the next cluster metadata read of a bound session once. The server never evicts a read from before
        ///     the sign-in.
        /// </summary>
        internal EvictionReason? RosterEviction;
        internal bool RejectRegister;
        internal EvictionReason RegisterRefusal = EvictionReason.InvalidCredentials;
        private int _evicted;
        private int _rosterEvicted;
        private readonly CancellationTokenSource _timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        internal readonly ConcurrentQueue<MockRequest> Writes = new();
        internal readonly ConcurrentQueue<MockRequest> Polls = new();
        internal readonly ConcurrentQueue<MockRequest> Sends = new();
        internal readonly ConcurrentQueue<MockRequest> Syncs = new();
        internal uint PartitionCount = 2;
        internal Func<MockRequest, byte[]> OnBind = Answer;
        internal Func<MockRequest, byte[]> OnRegister = Answer;
        internal Func<MockRequest, byte[]?>? OnCoordinator;
        internal Func<MockRequest, byte[]?>? OnPrimary;
        internal Func<MockRequest, byte[]?>? OnRoster;
        /// <summary>Answers a route lookup, or returns null for the default route.</summary>
        internal Func<MockRequest, byte[]?>? OnRoute;
        internal Func<MockRequest, byte[]> OnSend = request => Reply(request.Operation, new byte[4]);
        internal Func<MockRequest, byte[]> OnWrite = request => Result(request);
        internal Action<MockRequest, byte[]>? BeforeReply;
        /// <summary>Leaves a request to the coordinator parked when it returns true.</summary>
        internal Func<MockRequest, bool>? Parks;
        /// <summary>Holds the reply to a request until the returned task ends, without blocking the node.</summary>
        internal Func<MockRequest, Task>? HoldReply;
        internal Func<MockRequest, byte[]> OnPoll = request => Reply(request.Operation, new byte[40]);
        internal Func<MockRequest, byte[]> OnMetadata = request => Result(request);
        internal CancellationToken Token => _timeout.Token;

        internal RecoveryCluster(TimeSpan? timeout = null)
        {
            _timeout.CancelAfter(timeout ?? TimeSpan.FromSeconds(10));
            PrimaryEndpoint = _primary.Port;
            _coordinator.Serve(request => Parks?.Invoke(request) is true ? null
                : OnCoordinator?.Invoke(request) ?? Handle(request), BeforeReplyAsync);
            _primary.Serve(request => OnPrimary?.Invoke(request) ?? Handle(request), BeforeReplyAsync);
        }

        private Task BeforeReplyAsync(MockRequest request, byte[] reply)
        {
            BeforeReply?.Invoke(request, reply);
            return (HoldReply?.Invoke(request) ?? Task.CompletedTask).WaitAsync(Token);
        }

        internal byte[] Handle(MockRequest request)
        {
            if (request.Operation == (byte)VsrOperation.Register && RejectRegister)
            {
                return Eviction(RegisterRefusal);
            }
            if (request.Code == CommandCodes.PING_CODE && PingEviction is { } reason
                && Interlocked.Exchange(ref _evicted, 1) == 0)
            {
                return Eviction(reason);
            }
            if (request is { Code: CommandCodes.GET_CLUSTER_METADATA_CODE, Session: not 0 }
                && RosterEviction is { } rosterReason
                && Interlocked.Exchange(ref _rosterEvicted, 1) == 0)
            {
                return Eviction(rosterReason);
            }
            if (request.Operation == (byte)VsrOperation.Register)
            {
                return OnRegister(request);
            }
            if (request.Code == CommandCodes.GET_CLUSTER_METADATA_CODE)
            {
                if (OnRoster?.Invoke(request) is { } roster)
                {
                    return roster;
                }
                var body = new List<byte>();
                WriteString(body, "recovery");
                body.AddRange(BitConverter.GetBytes(2u));
                WriteNode(body, _coordinator.Port, !PrimaryLeads, 0);
                WriteNode(body, PrimaryEndpoint, PrimaryLeads, 1);
                return Reply(request.Operation, body.ToArray());
            }
            if (request.Code == CommandCodes.GET_PARTITION_ROUTE_CODE)
            {
                return OnRoute?.Invoke(request) ?? RouteReply(request, new PartitionContext(17, 0, 1), 1, PartitionCount);
            }
            if (request.Code == CommandCodes.BIND_SESSION_CODE)
            {
                return OnBind(request);
            }
            if (request.Code == CommandCodes.SYNC_CONSUMER_GROUP_CODE)
            {
                Syncs.Enqueue(request);
                return Reply(request.Operation, AssignmentBody(1, [0]));
            }
            if (request.Operation == (byte)VsrOperation.SendMessages)
            {
                Sends.Enqueue(request);
                return OnSend(request);
            }
            if (request.Operation == (byte)VsrOperation.StoreConsumerOffset)
            {
                Writes.Enqueue(request);
                return OnWrite(request);
            }
            if (request.Code == CommandCodes.POLL_MESSAGES_CODE)
            {
                Polls.Enqueue(request);
                return OnPoll(request);
            }
            if (request.Code == CommandCodes.GET_CONSUMER_OFFSET_CODE)
            {
                return Reply(request.Operation, []);
            }
            if (request.Operation == (byte)VsrOperation.Logout)
            {
                return Reply(request.Operation, []);
            }
            return ((VsrOperation)request.Operation).IsMetadata() ? OnMetadata(request) : Answer(request);
        }

        internal async Task UntilAsync(Func<bool> predicate)
        {
            while (!predicate())
            {
                await Task.Delay(5, Token);
            }
        }

        internal async Task<TcpMessageStream> ConnectAsync(int maxOperations = 256, TimeSpan? heartbeat = null,
            bool reconnect = true)
        {
            var client = new TcpMessageStream(new IggyClientConfigurator
            {
                BaseAddress = $"127.0.0.1:{_coordinator.Port}",
                Protocol = Protocol.Tcp,
                HeartbeatInterval = heartbeat ?? TimeSpan.FromHours(1),
                MaxPendingOperations = maxOperations,
                ReconnectionSettings = new ReconnectionSettings
                {
                    Enabled = reconnect,
                    InitialDelay = TimeSpan.FromMilliseconds(1),
                    WaitAfterReconnect = TimeSpan.Zero
                }
            }, NullLoggerFactory.Instance);
            await client.ConnectAsync(Token);
            await client.LoginUserAsync("user", "secret", Token);
            return client;
        }

        public void Dispose()
        {
            _timeout.Cancel();
            _coordinator.Dispose();
            _primary.Dispose();
            _timeout.Dispose();
        }
    }
}
