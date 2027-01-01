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

using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Text;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Extensions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Messages;
using Apache.Iggy.Publishers;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Partitioning = Apache.Iggy.Kinds.Partitioning;

namespace Apache.Iggy.Tests.UtilityTests;

public class SendUnitTests
{
    [Fact]
    public void ReadyUnit_AppendsAllMessages_AndReportsCount()
    {
        var messages = new[]
        {
            new Message(Guid.NewGuid(), new byte[] { 1 }), new Message(Guid.NewGuid(), new byte[] { 2, 3 })
        };
        var unit = new ReadyUnit(messages, null);

        Assert.Equal(2, unit.Count);

        using var payloadBuffer = new PooledBufferWriter();
        unit.Serialize(payloadBuffer);
        var wire = new List<Message>();
        unit.AppendWire(wire, payloadBuffer.Written);

        Assert.Equal(messages, wire);
    }

    [Fact]
    public void ReadyUnit_ReadyBytes_SumsPayloadLengths()
    {
        var unit = new ReadyUnit([
            new Message(Guid.NewGuid(), new byte[3]),
            new Message(Guid.NewGuid(), new byte[5])
        ], null);

        Assert.Equal(8, unit.ReadyBytes);
    }

    [Fact]
    public void ReadyUnit_OriginTimestampRange_SpansItsMessages()
    {
        var unit = new ReadyUnit([MessageAt(5), MessageAt(1), MessageAt(9)], null);

        Assert.Equal((1ul, 9ul), unit.OriginTimestampRange);
    }

    [Fact]
    public void TypedUnit_ReadyBytes_IsZero_BecauseBytesComeFromPayloadBuffer()
    {
        TypedUnit<byte[]> unit = TypedUnit<byte[]>.Batch([new byte[10]], new PassthroughSerializer());

        Assert.Equal(0, unit.ReadyBytes);
    }

    [Fact]
    public void ReadyUnit_HasNoDroppedValues()
    {
        var unit = new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null);

        Assert.Null(unit.DroppedValues);
    }

    [Fact]
    public void TypedUnit_ExposesOriginalValuesAsDroppedValues()
    {
        var payloads = new[] { new byte[] { 1 }, new byte[] { 2, 3 } };
        TypedUnit<byte[]> unit = TypedUnit<byte[]>.Batch(payloads, new PassthroughSerializer());

        Assert.Equal(payloads.Cast<object?>().ToArray(), unit.DroppedValues);
    }

    [Fact]
    public void ReadyUnit_Dispose_DisposesOwnerOnce()
    {
        var owner = new TrackingDisposable();
        var unit = new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], owner);

        unit.Dispose();

        Assert.Equal(1, owner.DisposeCount);
    }

    [Fact]
    public void ReadyUnit_NullOwner_DisposeIsNoOp()
    {
        var unit = new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null);

        var exception = Record.Exception(() => unit.Dispose());

        Assert.Null(exception);
    }

    [Fact]
    public void TypedUnit_Batch_SerializesIntoPayloadBuffer_AndSlicesInOrder()
    {
        var payloads = new[] { new byte[] { 1, 2 }, new byte[] { 3, 4, 5 }, new byte[] { 6 } };
        TypedUnit<byte[]> unit = TypedUnit<byte[]>.Batch(payloads, new PassthroughSerializer());

        using var payloadBuffer = new PooledBufferWriter(2);
        unit.Serialize(payloadBuffer);
        var wire = new List<Message>();
        unit.AppendWire(wire, payloadBuffer.Written);

        Assert.Equal(3, wire.Count);
        for (var i = 0; i < payloads.Length; i++)
        {
            Assert.Equal(payloads[i], wire[i].Payload.ToArray());
        }
    }

    [Fact]
    public void TypedUnit_Single_PreservesIdAndHeaders()
    {
        var id = Guid.NewGuid().ToUInt128();
        TypedUnit<byte[]> unit = TypedUnit<byte[]>.Single(new byte[] { 9, 9 }, id, null, new PassthroughSerializer());

        Assert.Equal(1, unit.Count);

        using var payloadBuffer = new PooledBufferWriter();
        unit.Serialize(payloadBuffer);
        var wire = new List<Message>();
        unit.AppendWire(wire, payloadBuffer.Written);

        Assert.Equal(id, wire[0].Header.Id);
        Assert.Equal(new byte[] { 9, 9 }, wire[0].Payload.ToArray());
    }

    [Fact]
    public async Task TypedUnit_StampsItsMessagesWithTheTimeItWasQueued()
    {
        var before = DateTimeOffsetUtils.ToUnixTimeMicroSeconds(DateTimeOffset.UtcNow);
        TypedUnit<byte[]> unit = TypedUnit<byte[]>.Batch([new byte[] { 1 }, new byte[] { 2 }],
            new PassthroughSerializer());
        var queued = DateTimeOffsetUtils.ToUnixTimeMicroSeconds(DateTimeOffset.UtcNow);
        await Task.Delay(5, TestContext.Current.CancellationToken);

        using var payloadBuffer = new PooledBufferWriter();
        unit.Serialize(payloadBuffer);
        var wire = new List<Message>();
        unit.AppendWire(wire, payloadBuffer.Written);

        var (earliest, latest) = unit.OriginTimestampRange;
        Assert.Equal(earliest, latest);
        Assert.InRange(earliest, before, queued);
        Assert.All(wire, message => Assert.Equal(earliest, message.Header.OriginTimestamp));
    }

    [Fact]
    public async Task Processor_SendsUnitWhole_AndDisposesOwnerOnce()
    {
        var sentCounts = new List<int>();
        Mock<IIggyClient> client = MockClient(sentCounts);
        var config = BackgroundConfig(10);

        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        processor.Start();

        var owner = new TrackingDisposable();
        var messages = new Message[25];
        for (var i = 0; i < messages.Length; i++)
        {
            messages[i] = new Message(Guid.NewGuid(), new[] { (byte)i });
        }

        await processor.EnqueueAsync(new ReadyUnit(messages, owner), CancellationToken.None);
        await WaitUntil(() => owner.DisposeCount == 1);

        Assert.Single(sentCounts);
        Assert.Equal(25, sentCounts[0]);
        Assert.Equal(1, owner.DisposeCount);
    }

    [Fact]
    public async Task Processor_FlushesOnByteLimit_BeforeCountLimit()
    {
        var sentCounts = new List<int>();
        Mock<IIggyClient> client = MockClient(sentCounts);
        // 100-byte messages, 250-byte cap => at most 3 messages per flush; the count limit never trips.
        var config = BackgroundConfig(1000);
        config.BackgroundMaxBatchBytes = 250;

        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);

        // Enqueue before Start so the first flush drains the full backlog in cap-sized chunks deterministically.
        for (var i = 0; i < 10; i++)
        {
            await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[100])], null),
                CancellationToken.None);
        }

        processor.Start();
        await WaitUntil(() => sentCounts.Sum() == 10);

        Assert.All(sentCounts, count => Assert.True(count <= 3, $"flush of {count} messages exceeded the byte cap"));
        Assert.Equal(10, sentCounts.Sum());
    }

    [Theory]
    [InlineData((ulong)uint.MaxValue, new[] { 2 })]
    [InlineData((ulong)uint.MaxValue + 1, new[] { 1, 1 })]
    public async Task Processor_FlushesBeforeAUnitThatSpreadsTheOriginTimestampsPastTheTcpLimit(ulong latest,
        int[] expectedCounts)
    {
        var sentCounts = new List<int>();
        Mock<IIggyClient> client = MockClient(sentCounts);
        var config = BackgroundConfig(10);

        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        await processor.EnqueueAsync(new ReadyUnit([MessageAt(0)], null), TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(new ReadyUnit([MessageAt(latest)], null), TestContext.Current.CancellationToken);
        processor.Start();
        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken).WaitAsync(TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);

        Assert.Equal(expectedCounts, sentCounts);
    }

    [Fact]
    public async Task Processor_SendsAZeroOriginTimestampApart_FromTheNewMessagesQueuedAfterIt()
    {
        var sentCounts = new List<int>();
        Mock<IIggyClient> client = MockClient(sentCounts);
        var config = BackgroundConfig(10);

        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        await processor.EnqueueAsync(new ReadyUnit([MessageAt(0)], null), TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(TypedUnit<byte[]>.Batch([new byte[] { 2 }], new PassthroughSerializer()),
            TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 3 })], null),
            TestContext.Current.CancellationToken);
        processor.Start();
        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken).WaitAsync(TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);

        Assert.Equal([1, 2], sentCounts);
    }

    [Fact]
    public async Task Processor_Dispose_DisposesQueuedOwners()
    {
        Mock<IIggyClient> client = MockClient(new List<int>());
        var config = BackgroundConfig(10);

        var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);

        var owner = new TrackingDisposable();
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], owner),
            CancellationToken.None);

        await processor.DisposeAsync();

        Assert.Equal(1, owner.DisposeCount);
    }

    [Fact]
    public async Task Processor_DrainStaysPending_UntilSendCompletes()
    {
        // Gate the send so the unit is in flight; the drain must not complete mid-flight.
        var gate = new TaskCompletionSource<SendMessagesResponse>();
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns(gate.Task);
        var config = BackgroundConfig(10);

        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        processor.Start();

        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            CancellationToken.None);

        var drain = processor.WaitForDrainAsync(CancellationToken.None);

        await Task.Delay(100, TestContext.Current.CancellationToken);
        Assert.False(drain.IsCompleted);

        gate.SetResult(new SendMessagesResponse { Confirmations = [] });
        await drain.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Processor_DoesNotResend_WhenTheSendOutcomeIsUnknown()
    {
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new VsrRequestOutcomeUnknownException(new IOException("connection reset")));
        var config = BackgroundConfig(1);
        config.EnableRetry = true;
        config.InitialRetryDelay = TimeSpan.FromMilliseconds(1);

        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        processor.Start();

        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            CancellationToken.None);
        await processor.WaitForDrainAsync(CancellationToken.None)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        client.Verify(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
            It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    public enum ResolutionOutcome
    {
        Committed,
        NotRetained,
        Rejected
    }

    [Theory]
    [InlineData(false, ResolutionOutcome.Committed)]
    [InlineData(true, ResolutionOutcome.Committed)]
    [InlineData(true, ResolutionOutcome.NotRetained)]
    [InlineData(true, ResolutionOutcome.Rejected)]
    public async Task Processor_ResolvesOwnRetainedSend_BeforeRetryingOnlyTheNewBatch(
        bool retry, ResolutionOutcome outcome)
    {
        const ulong operationId = 42;
        var unknown = new VsrRequestOutcomeUnknownException(new IOException("Reply lost."), operationId);
        var calls = new List<string>();
        var resolved = false;
        var sendToken = CancellationToken.None;
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(value => value.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns((Identifier _, Identifier _, Partitioning _, IList<Message> messages, CancellationToken token) =>
            {
                var payload = messages[0].Payload.Span[0];
                calls.Add($"send {payload}");
                if (payload == 1)
                {
                    return Task.FromException<SendMessagesResponse>(unknown);
                }
                if (!resolved)
                {
                    sendToken = token;
                    return Task.FromException<SendMessagesResponse>(new VsrLaneBlockedException(operationId));
                }
                Assert.Equal(sendToken, token);
                return Task.FromResult(new SendMessagesResponse { Confirmations = [] });
            });
        client.Setup(value => value.ResolveOperationAsync(operationId, It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns((ulong _, TimeSpan timeout, CancellationToken token) =>
            {
                calls.Add("resolve");
                Assert.Equal(sendToken, token);
                Assert.InRange(timeout, TimeSpan.FromMilliseconds(1), TimeSpan.FromSeconds(30));
                resolved = true;
                return outcome switch
                {
                    ResolutionOutcome.NotRetained => Task.FromException(new VsrOperationNotRetainedException(operationId)),
                    ResolutionOutcome.Rejected => Task.FromException(new IggyInvalidStatusCodeException(
                        VsrError.TOPIC_ID_NOT_FOUND, "The earlier send was rejected.", fromServer: true)
                    { Committed = true }),
                    _ => Task.CompletedTask
                };
            });
        var config = BackgroundConfig(1);
        config.EnableRetry = retry;
        config.InitialRetryDelay = TimeSpan.FromMilliseconds(1);
        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        var reported = CollectFailuresAsync(processor, 1);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 2 })], null),
            TestContext.Current.CancellationToken);
        processor.Start();
        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken).WaitAsync(TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);

        var failures = await reported;
        Assert.Equal(["send 1", "send 2", "resolve", "send 2"], calls);
        var failed = Assert.Single(failures);
        Assert.Same(unknown, failed.Exception);
        Assert.Equal(new byte[] { 1 }, Assert.Single(failed.FailedMessages).Payload.ToArray());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Processor_WhenResolutionRemainsUnknown_ShouldReportTheNewBatchAsBlocked(bool retry)
    {
        const ulong operationId = 42;
        var unknown = new VsrRequestOutcomeUnknownException(new IOException("Reply lost."), operationId);
        var blocked = new VsrLaneBlockedException(operationId);
        var sent = new List<byte>();
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(value => value.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns((Identifier _, Identifier _, Partitioning _, IList<Message> messages, CancellationToken _) =>
            {
                var payload = messages[0].Payload.Span[0];
                sent.Add(payload);
                return Task.FromException<SendMessagesResponse>(payload == 1 ? unknown : blocked);
            });
        client.Setup(value => value.ResolveOperationAsync(operationId, It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(unknown);
        var config = BackgroundConfig(1);
        config.EnableRetry = retry;
        config.InitialRetryDelay = TimeSpan.FromMilliseconds(1);
        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        var reported = CollectFailuresAsync(processor, 3);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 2 })], null),
            TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 3 })], null),
            TestContext.Current.CancellationToken);
        processor.Start();
        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken).WaitAsync(TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);

        var failures = await reported;
        Assert.Equal(new byte[] { 1, 2, 3 }, sent);
        Assert.Equal(3, failures.Count);
        Assert.Same(unknown, failures[0].Exception);
        Assert.Same(blocked, failures[1].Exception);
        Assert.Same(blocked, failures[2].Exception);
        Assert.Equal(new byte[] { 2 }, Assert.Single(failures[1].FailedMessages).Payload.ToArray());
        client.Verify(value => value.ResolveOperationAsync(operationId, It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()),
            Times.Exactly(2));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Processor_WhenAnotherProducerOwnsTheBlocker_ShouldNotResolveOrRetry(bool retry)
    {
        const ulong ownOperation = 42;
        const ulong foreignOperation = 84;
        var sent = new List<byte>();
        var blocked = new VsrLaneBlockedException(foreignOperation);
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(value => value.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns((Identifier _, Identifier _, Partitioning _, IList<Message> messages, CancellationToken _) =>
            {
                var payload = messages[0].Payload.Span[0];
                sent.Add(payload);
                return Task.FromException<SendMessagesResponse>(payload == 1
                    ? new VsrRequestOutcomeUnknownException(new IOException("Reply lost."), ownOperation)
                    : blocked);
            });
        var config = BackgroundConfig(1);
        config.EnableRetry = retry;
        config.InitialRetryDelay = TimeSpan.FromMilliseconds(1);
        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        var reported = CollectFailuresAsync(processor, 2);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 2 })], null),
            TestContext.Current.CancellationToken);
        processor.Start();
        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken).WaitAsync(TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);

        var failures = await reported;
        Assert.Equal(new byte[] { 1, 2 }, sent);
        Assert.Equal(2, failures.Count);
        Assert.Same(blocked, failures[1].Exception);
        client.Verify(value => value.ResolveOperationAsync(It.IsAny<ulong>(), It.IsAny<TimeSpan>(),
            It.IsAny<CancellationToken>()), Times.Never);
    }

    [Theory]
    [InlineData(VsrError.SHADOW_STREAM_READ_ONLY, 1)]
    [InlineData(VsrError.TRANSIENT_NOT_ACCEPTED, 3)]
    public async Task Processor_WhenTheServerRefusesASend_ShouldRetryOnlyARefusalThatCanChange(int status,
        int expectedAttempts)
    {
        var refusal = VsrError.FromServer(status, "Server rejected the request.");
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(value => value.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(refusal);
        var config = BackgroundConfig(1);
        config.EnableRetry = true;
        config.MaxRetryAttempts = 3;
        config.InitialRetryDelay = TimeSpan.FromMilliseconds(1);
        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        var reported = CollectFailuresAsync(processor, 1);
        processor.Start();

        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);
        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken).WaitAsync(TimeSpan.FromSeconds(5),
            TestContext.Current.CancellationToken);
        var failures = await reported;

        client.Verify(value => value.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
            It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()),
            Times.Exactly(expectedAttempts));
        var failed = Assert.Single(failures);
        Assert.Same(refusal, failed.Exception);
        Assert.Equal(expectedAttempts, failed.AttemptedRetries);
    }

    public enum HttpUnknownFailureMode
    {
        GatewayTimeout504,
        ClosedConnection,
        Timeout,
        Malformed2xx,
        UnknownCharset,
        MissingConfirmations,
        NullConfirmation,
        TruncatedBody
    }

    [Theory]
    [InlineData(HttpUnknownFailureMode.GatewayTimeout504)]
    [InlineData(HttpUnknownFailureMode.ClosedConnection)]
    [InlineData(HttpUnknownFailureMode.Timeout)]
    [InlineData(HttpUnknownFailureMode.Malformed2xx)]
    [InlineData(HttpUnknownFailureMode.UnknownCharset)]
    [InlineData(HttpUnknownFailureMode.MissingConfirmations)]
    [InlineData(HttpUnknownFailureMode.NullConfirmation)]
    [InlineData(HttpUnknownFailureMode.TruncatedBody)]
    public async Task Processor_OverHttp_DoesNotResend_WhenSendOutcomeIsUnknown(HttpUnknownFailureMode mode)
    {
        var sendPosts = 0;
        var handler = new ScriptedHttpSendHandler(async (request, ct) =>
        {
            if (request.Method == HttpMethod.Get && request.RequestUri!.AbsolutePath == "/streams/1/topics/1")
            {
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    RequestMessage = request,
                    Content = new StringContent(
                        """{"id":1,"created_at":0,"name":"t","size":0,"message_expiry":0,"compression_algorithm":1,"max_topic_size":0,"replication_factor":1,"messages_count":0,"partitions_count":1,"partitions":[{"id":0,"created_at":0,"segments_count":0,"current_offset":0,"size":0,"messages_count":0,"context":{"incarnation":17,"owner_generation":0,"metadata_op":1}}]}""",
                        Encoding.UTF8, "application/json")
                };
            }

            if (request.Method == HttpMethod.Post && request.RequestUri!.AbsolutePath == "/streams/1/topics/1/messages")
            {
                Interlocked.Increment(ref sendPosts);
                switch (mode)
                {
                    case HttpUnknownFailureMode.GatewayTimeout504:
                        return new HttpResponseMessage(HttpStatusCode.GatewayTimeout)
                        {
                            RequestMessage = request,
                            Content = new StringContent("gateway timeout", Encoding.UTF8, "text/plain")
                        };
                    case HttpUnknownFailureMode.ClosedConnection:
                        throw new HttpRequestException(HttpRequestError.ResponseEnded, "connection closed");
                    case HttpUnknownFailureMode.Timeout:
                        await Task.Delay(Timeout.Infinite, ct);
                        return new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = request };
                    case HttpUnknownFailureMode.TruncatedBody:
                        throw new IOException("Truncated reply.");
                    case HttpUnknownFailureMode.UnknownCharset:
                        var content = new StringContent("bad reply", Encoding.UTF8, "application/json");
                        content.Headers.ContentType!.CharSet = "invalid-charset";
                        return new HttpResponseMessage(HttpStatusCode.Created)
                        {
                            RequestMessage = request,
                            Content = content
                        };
                    case HttpUnknownFailureMode.MissingConfirmations:
                    case HttpUnknownFailureMode.NullConfirmation:
                        var json = mode == HttpUnknownFailureMode.MissingConfirmations
                            ? """{"confirmations":null}"""
                            : """{"confirmations":[null]}""";
                        return new HttpResponseMessage(HttpStatusCode.Created)
                        {
                            RequestMessage = request,
                            Content = new StringContent(json, Encoding.UTF8, "application/json")
                        };
                    case HttpUnknownFailureMode.Malformed2xx:
                        return new HttpResponseMessage(HttpStatusCode.OK)
                        {
                            RequestMessage = request,
                            Content = new StringContent("not-json", Encoding.UTF8, "application/json")
                        };
                }
            }

            return new HttpResponseMessage(HttpStatusCode.NotFound) { RequestMessage = request };
        });

        using var httpClient = new HttpClient(new TransientHttpRetryHandler(handler))
        {
            BaseAddress = new Uri("http://localhost"),
            Timeout = mode == HttpUnknownFailureMode.Timeout ? TimeSpan.FromMilliseconds(150) : TimeSpan.FromSeconds(30)
        };
        var client = new HttpMessageStream(httpClient);
        var config = BackgroundConfig(1);
        config.Partitioning = Partitioning.PartitionId(0);
        config.EnableRetry = true;
        config.MaxRetryAttempts = 3;
        config.InitialRetryDelay = TimeSpan.FromMilliseconds(5);

        await using var processor = new BackgroundMessageProcessor(client, config, NullLoggerFactory.Instance);
        var reported = CollectFailuresAsync(processor, 1);
        processor.Start();

        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);
        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        var failures = await reported;

        Assert.Equal(1, Volatile.Read(ref sendPosts));
        var failed = Assert.Single(failures);
        Assert.IsType<VsrRequestOutcomeUnknownException>(failed.Exception);
    }

    [Fact]
    public async Task Processor_DoesNotWrapSendTokenWithPerBatchCancelAfter()
    {
        var tokens = new List<CancellationToken>();
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns((Identifier _, Identifier _, Partitioning _, IList<Message> _, CancellationToken token) =>
            {
                tokens.Add(token);
                return Task.FromResult(new SendMessagesResponse { Confirmations = [] });
            });

        var config = BackgroundConfig(1);
        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        processor.Start();

        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 2 })], null),
            TestContext.Current.CancellationToken);
        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(2, tokens.Count);
        Assert.Equal(tokens[0], tokens[1]);
    }

    [Fact]
    public async Task Processor_ResolvesTwoOwnRetainedSends_BeforeDeliveringNewBatch()
    {
        const ulong op1 = 42;
        const ulong op2 = 43;
        var unknown1 = new VsrRequestOutcomeUnknownException(new IOException("lost 1"), op1);
        var unknown2 = new VsrRequestOutcomeUnknownException(new IOException("lost 2"), op2);
        var resolved1 = false;
        var resolved2 = false;
        var delivered3 = false;

        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns((Identifier _, Identifier _, Partitioning _, IList<Message> messages, CancellationToken _) =>
            {
                var payload = messages[0].Payload.Span[0];
                if (payload == 1)
                {
                    return Task.FromException<SendMessagesResponse>(unknown1);
                }

                if (payload == 2)
                {
                    return Task.FromException<SendMessagesResponse>(unknown2);
                }

                if (!resolved1)
                {
                    return Task.FromException<SendMessagesResponse>(new VsrLaneBlockedException(op1));
                }

                if (!resolved2)
                {
                    return Task.FromException<SendMessagesResponse>(new VsrLaneBlockedException(op2));
                }

                delivered3 = true;
                return Task.FromResult(new SendMessagesResponse { Confirmations = [] });
            });
        client.Setup(c => c.ResolveOperationAsync(It.IsAny<ulong>(), It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .Returns((ulong opId, TimeSpan _, CancellationToken _) =>
            {
                if (opId == op1)
                {
                    resolved1 = true;
                }
                else if (opId == op2)
                {
                    resolved2 = true;
                }

                return Task.CompletedTask;
            });

        var config = BackgroundConfig(1);
        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        var reported = CollectFailuresAsync(processor, 2);

        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 2 })], null),
            TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 3 })], null),
            TestContext.Current.CancellationToken);
        processor.Start();

        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        var failures = await reported;

        Assert.True(resolved1);
        Assert.True(resolved2);
        Assert.True(delivered3);
        Assert.Equal(2, failures.Count);
    }

    [Fact]
    public async Task Processor_WaitForDrain_ThrowsAfterDisposeDiscardsQueuedMessagesOnDisconnectedClient()
    {
        Func<ConnectionStateChangedEventArgs, Task>? handler = null;
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Disconnected);
        client.Setup(c => c.SubscribeConnectionEvents(It.IsAny<Func<ConnectionStateChangedEventArgs, Task>>()))
            .Callback((Func<ConnectionStateChangedEventArgs, Task> cb) => handler = cb);
        var config = BackgroundConfig(10);
        config.BackgroundFlushInterval = TimeSpan.FromMilliseconds(20);

        var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        await (handler?.Invoke(new ConnectionStateChangedEventArgs(ConnectionState.Authenticated,
            ConnectionState.Disconnected)) ?? Task.CompletedTask);
        processor.Start();
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);

        await processor.DisposeAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            processor.WaitForDrainAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Processor_WithLooseMockNotSettingState_StillSendsMessages()
    {
        var delivered = 0;
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new SendMessagesResponse { Confirmations = [] })
            .Callback((Identifier _, Identifier _, Partitioning _, IList<Message> messages, CancellationToken _) =>
                Interlocked.Add(ref delivered, messages.Count));

        await using var processor = new BackgroundMessageProcessor(client.Object, BackgroundConfig(1),
            NullLoggerFactory.Instance);
        processor.Start();
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);

        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.Equal(1, Volatile.Read(ref delivered));
    }

    [Fact]
    public async Task Processor_WhenDisconnectedPastMaxRetryDelay_PublishesFailureAndDrains()
    {
        Func<ConnectionStateChangedEventArgs, Task>? handler = null;
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.SubscribeConnectionEvents(It.IsAny<Func<ConnectionStateChangedEventArgs, Task>>()))
            .Callback((Func<ConnectionStateChangedEventArgs, Task> cb) => handler = cb);
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns((Identifier _, Identifier _, Partitioning _, IList<Message> _, CancellationToken _) =>
            {
                _ = handler?.Invoke(new ConnectionStateChangedEventArgs(ConnectionState.Authenticated,
                    ConnectionState.Disconnected));
                return Task.FromException<SendMessagesResponse>(new NotConnectedException());
            });

        var config = BackgroundConfig(1);
        config.EnableRetry = true;
        config.MaxRetryAttempts = 3;
        config.InitialRetryDelay = TimeSpan.FromMilliseconds(10);
        config.MaxRetryDelay = TimeSpan.FromMilliseconds(50);

        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        var failures = new ConcurrentQueue<MessageBatchFailedEventArgs>();
        processor.SubscribeOnMessageBatchFailed(args =>
        {
            failures.Enqueue(args);
            return Task.CompletedTask;
        });
        processor.Start();

        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);

        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await processor.DrainBatchFailuresAsync(TestContext.Current.CancellationToken);

        var failure = Assert.Single(failures);
        Assert.IsType<NotConnectedException>(failure.Exception);
    }

    [Fact]
    public async Task Processor_WhenBatchFailuresExceedPayloadByteCap_DeliversAllEventsWithPayloadsTrimmed()
    {
        var token = TestContext.Current.CancellationToken;
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.FromException<SendMessagesResponse>(
                new VsrRequestOutcomeUnknownException(new IOException("lost"), 42)));

        var config = BackgroundConfig(1);
        config.EnableRetry = false;
        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance,
            maxQueuedFailurePayloadBytes: 2048);

        var received = new ConcurrentQueue<MessageBatchFailedEventArgs>();
        processor.SubscribeOnMessageBatchFailed(async args =>
        {
            received.Enqueue(args);
            firstEntered.TrySetResult();
            await release.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        });
        processor.Start();

        var payload = new byte[1024];
        for (var i = 0; i < 6; i++)
        {
            await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), payload)], null), token);
        }

        await processor.WaitForDrainAsync(token).WaitAsync(TimeSpan.FromSeconds(5), token);
        await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        release.TrySetResult();
        await processor.DrainBatchFailuresAsync(token);

        Assert.Equal(6, received.Count);
        Assert.All(received, e =>
        {
            var unknown = Assert.IsType<VsrRequestOutcomeUnknownException>(e.Exception);
            Assert.Equal(42ul, unknown.OperationId);
            Assert.Single(e.FailedMessages);
        });
        Assert.Contains(received, e => e.DroppedPayloadCount == 1 && e.FailedMessages[0].Payload.IsEmpty);
    }

    [Fact]
    public async Task Processor_DisposeTimeout_StillDeliversUnknownOutcomeEventWithOperationId()
    {
        const ulong operationId = 99;
        var sendStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var canceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new TaskCompletionSource<MessageBatchFailedEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);

        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns(async (Identifier _, Identifier _, Partitioning _, IList<Message> _, CancellationToken ct) =>
            {
                sendStarted.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, ct);
                }
                catch (OperationCanceledException)
                {
                    canceled.SetResult();
                    await release.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
                    throw new VsrRequestOutcomeUnknownException(new IOException("cancelled on wire"), operationId);
                }

                return new SendMessagesResponse { Confirmations = [] };
            });

        var config = BackgroundConfig(1);
        config.BackgroundDisposalTimeout = TimeSpan.FromMilliseconds(50);
        var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        processor.SubscribeOnMessageBatchFailed(args =>
        {
            received.TrySetResult(args);
            return Task.CompletedTask;
        });
        processor.Start();

        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);
        await sendStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        var disposing = processor.DisposeAsync().AsTask();
        await canceled.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.False(disposing.IsCompleted);
        release.SetResult();
        await disposing;

        var failure = await received.Task.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken);
        var unknown = Assert.IsType<VsrRequestOutcomeUnknownException>(failure.Exception);
        Assert.Equal(operationId, unknown.OperationId);
    }

    [Fact]
    public async Task Processor_DisposeWithQueuedBatchFailures_DeliversAllBeforeReturning()
    {
        const int batches = 3;
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.FromException<SendMessagesResponse>(new IOException("lost")));

        var processor = new BackgroundMessageProcessor(client.Object, BackgroundConfig(1), NullLoggerFactory.Instance);
        var delivered = 0;
        processor.SubscribeOnMessageBatchFailed(async _ =>
        {
            await Task.Delay(50);
            Interlocked.Increment(ref delivered);
        });
        processor.Start();
        for (var i = 0; i < batches; i++)
        {
            await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
                TestContext.Current.CancellationToken);
        }

        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await processor.DisposeAsync();

        Assert.Equal(batches, Volatile.Read(ref delivered));
    }

    [Fact]
    public async Task Processor_WhenDisconnectedBetweenRetries_WaitsForReconnectAndPreservesOrder()
    {
        var state = ConnectionState.Authenticated;
        Func<ConnectionStateChangedEventArgs, Task>? handler = null;
        var firstFailed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waitingForConnection = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var delivered = new List<byte>();
        var failedOnce = false;

        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(() =>
        {
            var observed = state;
            if (firstFailed.Task.IsCompleted && observed == ConnectionState.Disconnected)
            {
                waitingForConnection.TrySetResult();
            }

            return observed;
        });
        client.Setup(c => c.SubscribeConnectionEvents(It.IsAny<Func<ConnectionStateChangedEventArgs, Task>>()))
            .Callback((Func<ConnectionStateChangedEventArgs, Task> cb) => handler = cb);
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns((Identifier _, Identifier _, Partitioning _, IList<Message> messages, CancellationToken _) =>
            {
                var payload = messages[0].Payload.Span[0];
                if (payload == 1 && !failedOnce)
                {
                    failedOnce = true;
                    state = ConnectionState.Disconnected;
                    _ = handler?.Invoke(new ConnectionStateChangedEventArgs(ConnectionState.Authenticated,
                        ConnectionState.Disconnected));
                    firstFailed.TrySetResult();
                    return Task.FromException<SendMessagesResponse>(new IOException("dropped"));
                }

                if (state != ConnectionState.Authenticated)
                {
                    return Task.FromException<SendMessagesResponse>(new NotConnectedException());
                }

                delivered.Add(payload);
                return Task.FromResult(new SendMessagesResponse { Confirmations = [] });
            });

        var config = BackgroundConfig(1);
        config.EnableRetry = true;
        config.MaxRetryAttempts = 3;
        config.InitialRetryDelay = TimeSpan.FromMilliseconds(10);
        config.MaxRetryDelay = TimeSpan.FromSeconds(5);

        await using var processor = new BackgroundMessageProcessor(client.Object, config, NullLoggerFactory.Instance);
        var failures = new ConcurrentQueue<MessageBatchFailedEventArgs>();
        processor.SubscribeOnMessageBatchFailed(args =>
        {
            failures.Enqueue(args);
            return Task.CompletedTask;
        });
        processor.Start();

        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 1 })], null),
            TestContext.Current.CancellationToken);
        await processor.EnqueueAsync(new ReadyUnit([new Message(Guid.NewGuid(), new byte[] { 2 })], null),
            TestContext.Current.CancellationToken);

        await firstFailed.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await WaitUntil(() => processor.IsWaitingForConnection);

        state = ConnectionState.Authenticated;
        await (handler?.Invoke(new ConnectionStateChangedEventArgs(ConnectionState.Disconnected,
            ConnectionState.Authenticated)) ?? Task.CompletedTask);

        await processor.WaitForDrainAsync(TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Empty(failures);
        Assert.Equal(new byte[] { 1, 2 }, delivered);
    }

    private sealed class ScriptedHttpSendHandler(
        Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> handle) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            return handle(request, cancellationToken);
        }
    }

    private static Mock<IIggyClient> MockClient(List<int> sentCounts)
    {
        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(c => c.SendMessagesAsync(It.IsAny<Identifier>(), It.IsAny<Identifier>(),
                It.IsAny<Partitioning>(), It.IsAny<IList<Message>>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(new SendMessagesResponse { Confirmations = [] })
            .Callback((Identifier _, Identifier _, Partitioning _, IList<Message> messages, CancellationToken _) =>
                sentCounts.Add(messages.Count));
        return client;
    }

    private static Message MessageAt(ulong originTimestamp)
    {
        var message = new Message(Guid.NewGuid(), new byte[] { 1 });
        message.Header = message.Header with { OriginTimestamp = originTimestamp };
        return message;
    }

    private static IggyPublisherConfig BackgroundConfig(int batchSize)
    {
        return new IggyPublisherConfig
        {
            StreamId = Identifier.Numeric(1),
            TopicId = Identifier.Numeric(1),
            BackgroundBatchSize = batchSize,
            BackgroundQueueCapacity = 1000,
            BackgroundFlushInterval = TimeSpan.FromMilliseconds(10),
            BackgroundDisposalTimeout = TimeSpan.FromSeconds(5),
            EnableRetry = false
        };
    }

    private static async Task<IReadOnlyList<MessageBatchFailedEventArgs>> CollectFailuresAsync(
        BackgroundMessageProcessor processor, int count)
    {
        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failures = new ConcurrentQueue<MessageBatchFailedEventArgs>();
        var seen = 0;
        processor.SubscribeOnMessageBatchFailed(failure =>
        {
            failures.Enqueue(failure);
            if (Interlocked.Increment(ref seen) == count)
            {
                received.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await received.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await processor.DrainBatchFailuresAsync(TestContext.Current.CancellationToken);
        return failures.ToArray();
    }

    private static async Task WaitUntil(Func<bool> condition)
    {
        var stopwatch = Stopwatch.StartNew();
        while (!condition())
        {
            if (stopwatch.Elapsed > TimeSpan.FromSeconds(5))
            {
                throw new TimeoutException("Condition was not met in time.");
            }

            await Task.Delay(5);
        }
    }

    private sealed class TrackingDisposable : IDisposable
    {
        public int DisposeCount { get; private set; }

        public void Dispose()
        {
            DisposeCount++;
        }
    }

    private sealed class PassthroughSerializer : ISerializer<byte[]>
    {
        public void Serialize(byte[] data, IBufferWriter<byte> writer)
        {
            data.CopyTo(writer.GetSpan(data.Length));
            writer.Advance(data.Length);
        }
    }
}
