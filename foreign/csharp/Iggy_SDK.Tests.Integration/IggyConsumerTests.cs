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

using System.Diagnostics;
using System.Text;
using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Extensions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.Kinds;
using Apache.Iggy.Messages;
using Apache.Iggy.Tests.Integrations.Attributes;
using Apache.Iggy.Tests.Integrations.Fixtures;
using Shouldly;
using Partitioning = Apache.Iggy.Kinds.Partitioning;

namespace Apache.Iggy.Tests.Integrations;

public class IggyConsumerTests
{
    [ClassDataSource<IggyServerFixture>(Shared = SharedType.PerAssembly)]
    public required IggyServerFixture Fixture { get; init; }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task InitAsync_WithSingleConsumer_Should_Initialize_Successfully(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(1))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPartitions(0)
            .Build();

        await Should.NotThrowAsync(() => consumer.InitAsync());
        await consumer.DisposeAsync();
    }

    [Test]
    [SkipHttp]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task InitAsync_WithConsumerGroup_Should_Initialize_Successfully(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.Group("test-group-init"))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithConsumerGroup("test-group-init")
            .Build();

        await Should.NotThrowAsync(() => consumer.InitAsync());
        await consumer.DisposeAsync();
    }

    [Test]
    [SkipHttp]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task InitAsync_NewClient_Should_Initialize_Successfully(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var clientAddress = await Fixture.GetIggyAddressAsync(protocol);

        var consumer = IggyConsumerBuilder
            .Create(Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(2))
            .WithConnection(protocol, clientAddress, "iggy", "iggy")
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPartitions(1)
            .WithConsumerGroup("test-group-init")
            .Build();

        await Should.NotThrowAsync(() => consumer.InitAsync());
        await consumer.DisposeAsync();
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task InitAsync_CalledTwice_Should_NotThrow(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(2))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPartitions(1)
            .Build();

        await consumer.InitAsync();
        await Should.NotThrowAsync(() => consumer.InitAsync());
        await consumer.DisposeAsync();
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task ReceiveAsync_WithoutInit_Should_Throw_ConsumerNotInitializedException(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(3))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPartitions(1)
            .Build();

        await Should.ThrowAsync<ConsumerNotInitializedException>(async () =>
        {
            IAsyncEnumerator<ReceivedMessage> enumerator = consumer.ReceiveAsync().GetAsyncEnumerator();
            await enumerator.MoveNextAsync();
        });

        await consumer.DisposeAsync();
    }

    [Test]
    [SkipHttp]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task InitAsync_WithConsumerGroup_Should_CreateGroup_WhenNotExists(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var groupName = $"test-group-create-{Guid.NewGuid()}";
        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.Group(groupName))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithConsumerGroup(groupName)
            .Build();

        await consumer.InitAsync();

        var group = await client.GetConsumerGroupByIdAsync(Identifier.String(testStream.StreamId),
            Identifier.String(testStream.TopicId),
            Identifier.String(groupName));

        group.ShouldNotBeNull();
        group.Name.ShouldBe(groupName);

        await consumer.DisposeAsync();
    }

    [Test]
    [SkipHttp]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task InitAsync_WithConsumerGroup_Should_Throw_WhenGroupNotExists_AndAutoCreateDisabled(
        Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var groupName = $"nonexistent-group-{Guid.NewGuid()}";
        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.Group(groupName))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithConsumerGroup(groupName, false)
            .Build();

        var error = await Should.ThrowAsync<ConsumerGroupNotFoundException>(() => consumer.InitAsync());
        error.StatusCode.ShouldBe(ConsumerGroupNotFoundException.STATUS_CODE);
        await consumer.DisposeAsync();
    }

    [Test]
    [SkipHttp]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task InitAsync_WithConsumerGroup_Should_JoinGroup_Successfully(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var groupName = $"test-group-join-{Guid.NewGuid()}";

        await client.CreateConsumerGroupAsync(Identifier.String(testStream.StreamId),
            Identifier.String(testStream.TopicId),
            groupName);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.Group(groupName))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithConsumerGroup(groupName, false)
            .Build();

        await Should.NotThrowAsync(() => consumer.InitAsync());
        await consumer.DisposeAsync();
    }

    [Test]
    [SkipHttp]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task DisposeAsync_Should_LeaveConsumerGroup(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var groupName = $"test-group-leave-{Guid.NewGuid()}";

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.Group(groupName))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithConsumerGroup(groupName)
            .Build();

        await consumer.InitAsync();
        await consumer.DisposeAsync();

        var group = await client.GetConsumerGroupByIdAsync(Identifier.String(testStream.StreamId),
            Identifier.String(testStream.TopicId),
            Identifier.String(groupName));

        group.ShouldNotBeNull();
        group.MembersCount.ShouldBe(0u);
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task ReceiveAsync_WithSingleConsumer_Should_ReceiveMessages_Successfully(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(10))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPartitions(1)
            .Build();

        await consumer.InitAsync();

        var receivedCount = 0;
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await foreach (var message in consumer.ReceiveAsync(cts.Token))
        {
            message.ShouldNotBeNull();
            message.Message.ShouldNotBeNull();
            message.Message.Payload.ShouldNotBeNull();
            message.Status.ShouldBe(MessageStatus.Success);
            message.PartitionId.ShouldBe(1u);

            receivedCount++;
            if (receivedCount >= 10)
            {
                break;
            }
        }

        receivedCount.ShouldBeGreaterThanOrEqualTo(10);
        await consumer.DisposeAsync();
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task ReceiveAsync_WithBatchSize_Should_RespectBatchSize(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var batchSize = 5u;
        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(11))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPollOptions(new PollOptions { Count = batchSize, MaxWait = TimeSpan.FromSeconds(1) })
            .WithPartitions(1)
            .Build();

        await consumer.InitAsync();

        var receivedCount = 0;
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await foreach (var message in consumer.ReceiveAsync(cts.Token))
        {
            message.ShouldNotBeNull();
            receivedCount++;
            if (receivedCount >= batchSize)
            {
                break;
            }
        }

        receivedCount.ShouldBe((int)batchSize);
        await consumer.DisposeAsync();
    }

    /// <summary>
    ///     The poll after the backlog waits on the server, so a message sent after an idle period wakes it long
    ///     before its max wait ends, and no sleep between polls delays it. It runs alone, because the load of the other
    ///     tests stretches the delivery past the bound.
    /// </summary>
    [Test]
    [NotInParallel]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task ReceiveAsync_After_AnIdlePeriod_Should_Deliver_ANewMessage_Promptly(Protocol protocol)
    {
        var idlePeriod = TimeSpan.FromSeconds(1);
        var promptDelivery = TimeSpan.FromSeconds(2);
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol, 1, 1);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(12))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPartitions(0)
            .WithPollOptions(new PollOptions { MaxWait = TimeSpan.FromSeconds(10) })
            .Build();

        await consumer.InitAsync();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var messages = consumer.ReceiveAsync(cts.Token).GetAsyncEnumerator(cts.Token);
        (await messages.MoveNextAsync()).ShouldBeTrue();
        messages.Current.Message.Header.Offset.ShouldBe(0ul);

        var next = messages.MoveNextAsync().AsTask();
        await Task.Delay(idlePeriod);
        next.IsCompleted.ShouldBeFalse();
        var sent = Stopwatch.StartNew();
        await client.SendMessagesAsync(Identifier.String(testStream.StreamId),
            Identifier.String(testStream.TopicId),
            Partitioning.PartitionId(0),
            new Message(Guid.NewGuid(), "after the idle period"u8.ToArray()));

        (await next).ShouldBeTrue();
        sent.Elapsed.ShouldBeLessThan(promptDelivery);
        messages.Current.Message.Header.Offset.ShouldBe(1ul);
        await consumer.DisposeAsync();
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task ReceiveAsync_WithAutoCommitAfterReceive_Should_StoreOffset(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumerId = protocol == Protocol.Tcp ? 20 : 120;
        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(consumerId))
            .WithPollingStrategy(PollingStrategy.First())
            .WithPartitions(1)
            .WithPollOptions(new PollOptions
            {
                MaxWait = TimeSpan.FromSeconds(1),
                Commit = CommitPolicy.Auto(new AutoCommit { Every = CommitEvery.Message })
            })
            .Build();

        await consumer.InitAsync();

        ulong lastOffset = 0;
        var receivedCount = 0;
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await foreach (var message in consumer.ReceiveAsync(cts.Token))
        {
            lastOffset = message.CurrentOffset;
            receivedCount++;
            if (receivedCount >= 5)
            {
                break;
            }
        }

        await consumer.DisposeAsync();

        var offset = await client.GetOffsetAsync(Consumer.New(consumerId),
            Identifier.String(testStream.StreamId),
            Identifier.String(testStream.TopicId),
            1u);

        offset.ShouldNotBeNull();
        receivedCount.ShouldBe(5);
        lastOffset.ShouldBe(4ul);
        // Shutdown counts the last message handed over.
        offset.StoredOffset.ShouldBe(4ul);
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task ReceiveAsync_WithAutoCommitAfterPoll_Should_StoreOffset(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumerId = protocol == Protocol.Tcp ? 21 : 121;
        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(consumerId))
            .WithPollingStrategy(PollingStrategy.First())
            .WithPartitions(1)
            .WithPollOptions(new PollOptions { MaxWait = TimeSpan.FromSeconds(1), Commit = CommitPolicy.OnRead })
            .Build();

        await consumer.InitAsync();

        ulong lastOffset = 0;
        var receivedCount = 0;
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await foreach (var message in consumer.ReceiveAsync(cts.Token))
        {
            lastOffset = message.CurrentOffset;
            receivedCount++;
            if (receivedCount >= 5)
            {
                break;
            }
        }

        await consumer.DisposeAsync();

        var offset = await client.GetOffsetAsync(Consumer.New(consumerId),
            Identifier.String(testStream.StreamId),
            Identifier.String(testStream.TopicId),
            1u);

        offset.ShouldNotBeNull();
        offset.StoredOffset.ShouldBe(4ul);
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task CommitAsync_Should_StoreTheOffsetOfAReceivedMessage(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumerId = protocol == Protocol.Tcp ? 30 : 130;
        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(consumerId))
            .WithPollingStrategy(PollingStrategy.First())
            .WithPartitions(1)
            .Build();

        await consumer.InitAsync();
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        ReceivedMessage? received = null;
        await foreach (var message in consumer.ReceiveAsync(cts.Token))
        {
            received = message;
            break;
        }

        await consumer.CommitAsync(received!.Checkpoint!);

        var offset = await client.GetOffsetAsync(Consumer.New(consumerId),
            Identifier.String(testStream.StreamId),
            Identifier.String(testStream.TopicId),
            1u);

        offset.ShouldNotBeNull();
        offset.StoredOffset.ShouldBe(received.CurrentOffset);

        await consumer.DisposeAsync();
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task DisposeAsync_Should_NotThrow(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(40))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPartitions(1)
            .Build();

        await consumer.InitAsync();
        await Should.NotThrowAsync(async () => await consumer.DisposeAsync());
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task DisposeAsync_CalledTwice_Should_NotThrow(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(41))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPartitions(1)
            .Build();

        await consumer.InitAsync();
        await consumer.DisposeAsync();
        await Should.NotThrowAsync(async () => await consumer.DisposeAsync());
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task DisposeAsync_WithoutInit_Should_NotThrow(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(42))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPartitions(1)
            .Build();

        await Should.NotThrowAsync(async () => await consumer.DisposeAsync());
    }

    /// <summary>
    ///     Over TCP the routing of a missing partition fails at once. Over HTTP the poll of a missing partition is a
    ///     lasting refusal, which the reader retries with a growing wait and reports only after six in a row.
    /// </summary>
    [Test]
    [SkipHttp]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task OnPollingError_Should_Fire_WhenPollingFails(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var errorFired = false;
        Exception? capturedError = null;

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(50))
            .WithPollingStrategy(PollingStrategy.Next())
            .WithPartitions(999)
            .SubscribeOnPollingError(error =>
            {
                errorFired = true;
                capturedError = error.Exception;
                return Task.CompletedTask;
            })
            .Build();

        await consumer.InitAsync();

        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        try
        {
            await foreach (var message in consumer.ReceiveAsync(cts.Token))
            {
                // Should not receive any messages
            }
        }
        catch (OperationCanceledException)
        {
        }

        errorFired.ShouldBeTrue();
        capturedError.ShouldNotBeNull();

        await consumer.DisposeAsync();
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task ReceiveAsync_WithOffsetStrategy_Should_StartFromOffset(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var startOffset = 10ul;
        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(60))
            .WithPollingStrategy(PollingStrategy.Offset(startOffset))
            .WithPartitions(1)
            .Build();

        await consumer.InitAsync();

        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var firstMessage = true;

        await foreach (var message in consumer.ReceiveAsync(cts.Token))
        {
            if (firstMessage)
            {
                message.CurrentOffset.ShouldBeGreaterThanOrEqualTo(startOffset);
                break;
            }
        }

        await consumer.DisposeAsync();
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task ReceiveAsync_WithFirstStrategy_Should_StartFromBeginning(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(61))
            .WithPollingStrategy(PollingStrategy.First())
            .WithPartitions(1)
            .Build();

        await consumer.InitAsync();

        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await foreach (var message in consumer.ReceiveAsync(cts.Token))
        {
            message.CurrentOffset.ShouldBe(0ul);
            break;
        }

        await consumer.DisposeAsync();
    }

    [Test]
    [MethodDataSource<IggyServerFixture>(nameof(IggyServerFixture.ProtocolData))]
    public async Task ReceiveAsync_WithLastStrategy_Should_StartFromEnd(Protocol protocol)
    {
        var client = await Fixture.CreateAuthenticatedClient(protocol);

        var testStream = await CreateTestStreamWithMessages(client, protocol);

        var consumer = IggyConsumerBuilder
            .Create(client,
                Identifier.String(testStream.StreamId),
                Identifier.String(testStream.TopicId),
                Consumer.New(62))
            .WithPollingStrategy(PollingStrategy.Last())
            .WithPartitions(1)
            .WithPollOptions(new PollOptions { Count = 10, MaxWait = TimeSpan.FromSeconds(1) })
            .Build();

        await consumer.InitAsync();

        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var messageReceived = false;

        await foreach (var message in consumer.ReceiveAsync(cts.Token))
        {
            message.CurrentOffset.ShouldBeGreaterThan(0ul);
            messageReceived = true;
            break;
        }

        messageReceived.ShouldBeTrue();
        await consumer.DisposeAsync();
    }

    public static IEnumerable<Func<(Protocol, CommitMode, bool)>> ConsumerResumeData()
    {
        return from protocol in IggyServerFixture.ProtocolData()
               from mode in new[] { CommitMode.Manual, CommitMode.OnRead, CommitMode.Auto }
               from rented in new[] { false, true }
               select new Func<(Protocol, CommitMode, bool)>(() => (protocol(), mode, rented));
    }

    [Test]
    [MethodDataSource(nameof(ConsumerResumeData))]
    public async Task Consumer_After_PartialIteration_Should_Resume_UnreadMessages(
        Protocol protocol, CommitMode mode, bool rented)
    {
        using var client = await Fixture.CreateAuthenticatedClient(protocol);
        var testStream = await CreateTestStreamWithMessages(client, protocol, 1, 6);
        var stream = Identifier.String(testStream.StreamId);
        var topic = Identifier.String(testStream.TopicId);
        var identity = Consumer.New("resume-iteration");
        var commit = mode switch
        {
            CommitMode.OnRead => CommitPolicy.OnRead,
            CommitMode.Auto => CommitPolicy.Auto(new AutoCommit
            { Interval = TimeSpan.FromHours(1), After = CommitAfter.Processing }),
            _ => CommitPolicy.Manual
        };
        await using var consumer = IggyConsumerBuilder.Create(client, stream, topic, identity)
            .WithPartitions(0)
            .WithPollingStrategy(PollingStrategy.First())
            .WithPollOptions(new PollOptions { Count = 2, MaxWait = TimeSpan.FromSeconds(1), Commit = commit })
            .Build();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await consumer.InitAsync(timeout.Token);
        List<ulong> offsets = [];
        for (var iteration = 0; iteration < 3; iteration++)
        {
            if (rented)
            {
                await foreach (var message in consumer.ReceiveRentedAsync(timeout.Token))
                {
                    using (message) { offsets.Add(message.CurrentOffset); }
                    break;
                }
            }
            else
            {
                await foreach (var message in consumer.ReceiveAsync(timeout.Token))
                {
                    offsets.Add(message.CurrentOffset);
                    break;
                }
            }
        }
        offsets.ShouldBe([0ul, 1ul, 2ul]);
        await consumer.ShutdownAsync();
        await using var restarted = await client.Reader(stream, topic, identity)
            .WithPartitions(0)
            .WithStart(PollingStrategy.Next())
            .WithOptions(new PollOptions { Count = 1, MaxWait = TimeSpan.FromSeconds(1), Commit = CommitPolicy.Manual })
            .BuildAsync();
        var batch = await restarted.NextAsync(timeout.Token);
        batch.Messages.Single().Header.Offset.ShouldBe(mode == CommitMode.Manual ? 0ul : 3ul);
    }

    private async Task<TestStreamInfo> CreateTestStreamWithMessages(IIggyClient client, Protocol protocol,
        uint partitionsCount = 5, int messagesPerPartition = 100)
    {
        var streamId = $"stream_{Guid.NewGuid()}_{protocol.ToString().ToLowerInvariant()}";
        var topicId = "test_topic";

        await client.CreateStreamAsync(streamId);
        await client.CreateTopicAsync(Identifier.String(streamId), topicId, partitionsCount);

        for (uint partitionId = 0; partitionId < partitionsCount; partitionId++)
        {
            var messages = new List<Message>();
            for (var i = 0; i < messagesPerPartition; i++)
            {
                var message = new Message(Guid.NewGuid(),
                    Encoding.UTF8.GetBytes($"Test message {i} for partition {partitionId}"));
                messages.Add(message);
            }

            await client.SendMessagesAsync(Identifier.String(streamId),
                Identifier.String(topicId),
                Partitioning.PartitionId((int)partitionId),
                messages);
        }

        return new TestStreamInfo(streamId, topicId, partitionsCount, messagesPerPartition);
    }

    private record TestStreamInfo(string StreamId, string TopicId, uint PartitionsCount, int MessagesPerPartition);
}
