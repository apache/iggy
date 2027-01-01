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
using System.Reflection;
using System.Text;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.IggyClient;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Publishers;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;

namespace Apache.Iggy.Tests.PublisherTests;

public class IggyPublisherBuilderTests
{
    private static readonly Identifier StreamId = Identifier.Numeric(1);
    private static readonly Identifier TopicId = Identifier.Numeric(1);

    [Fact]
    public void Build_WithDefaultSocketBufferSizes_CreatesTheClient()
    {
        var builder = IggyPublisherBuilder
            .Create(StreamId, TopicId)
            .WithConnection(Protocol.Tcp, "127.0.0.1:8090", "user", "pass");

        Assert.Null(builder.Config.ReceiveBufferSize);
        Assert.Null(builder.Config.SendBufferSize);
        Assert.NotNull(builder.Build());
    }

    [Theory]
    [InlineData(0, null)]
    [InlineData(-1, null)]
    [InlineData(null, 0)]
    [InlineData(null, -1)]
    public void Build_WithNonPositiveSocketBufferSize_Throws(int? receiveBufferSize, int? sendBufferSize)
    {
        var builder = IggyPublisherBuilder
            .Create(StreamId, TopicId)
            .WithConnection(Protocol.Tcp, "127.0.0.1:8090", "user", "pass",
                receiveBufferSize: receiveBufferSize, sendBufferSize: sendBufferSize);

        Assert.Throws<InvalidOperationException>(() => builder.Build());
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("\t\n")]
    public void Build_WithAnEmptyOrBlankClientRack_Throws(string clientRack)
    {
        var builder = IggyPublisherBuilder
            .Create(StreamId, TopicId)
            .WithConnection(Protocol.Tcp, "127.0.0.1:8090", "user", "pass");
        builder.Config.ClientRack = clientRack;

        var error = Assert.Throws<InvalidOperationException>(() => builder.Build());

        Assert.Contains("ClientRack", error.Message);
    }

    [Fact]
    public void TypedBuild_OverTcp_CreatesTheClient()
    {
        IggyPublisherBuilder<string> builder
            = IggyPublisherBuilder<string>.Create(StreamId, TopicId, new StringSerializer());
        builder.WithConnection(Protocol.Tcp, "127.0.0.1:8090", "user", "pass");

        Assert.NotNull(builder.Build());
    }

    [Fact]
    public void TypedBuild_WithAClientRack_CreatesTheClientInTheRack()
    {
        var builder = IggyPublisherBuilder<string>.Create(StreamId, TopicId, new StringSerializer())
            .WithClientRack("zone-a");
        builder.WithConnection(Protocol.Tcp, "127.0.0.1:8090", "user", "pass");

        Assert.NotNull(builder.Build());

        var configuration = (IggyClientConfigurator)typeof(TcpMessageStream)
            .GetField("_configuration", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(Assert.IsType<TcpMessageStream>(builder.IggyClient))!;
        Assert.Equal("zone-a", configuration.ClientRack);
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("\t\n")]
    public void TypedBuild_WithAnEmptyOrBlankClientRack_Throws(string clientRack)
    {
        var builder = IggyPublisherBuilder<string>.Create(StreamId, TopicId, new StringSerializer())
            .WithClientRack(clientRack);
        builder.WithConnection(Protocol.Tcp, "127.0.0.1:8090", "user", "pass");

        var error = Assert.Throws<InvalidOperationException>(() => builder.Build());

        Assert.Contains("ClientRack", error.Message);
    }

    [Fact]
    public void Build_AndConstructor_WithNegativeBackoffMultiplier_Throw()
    {
        var builder = IggyPublisherBuilder
            .Create(StreamId, TopicId)
            .WithConnection(Protocol.Tcp, "127.0.0.1:8090", "user", "pass")
            .WithRetry(enabled: true, backoffMultiplier: -1.0);

        Assert.Throws<InvalidOperationException>(() => builder.Build());

        var client = new Mock<IIggyClient>();
        var config = new IggyPublisherConfig
        {
            StreamId = StreamId,
            TopicId = TopicId,
            EnableRetry = true,
            RetryBackoffMultiplier = -1.0
        };

        Assert.Throws<InvalidOperationException>(() =>
            new IggyPublisher(client.Object, config, NullLogger<IggyPublisher>.Instance));
    }

    [Fact]
    public async Task InitAsync_CalledConcurrently_ReadsStreamOnceAndStartsSingleBackgroundLoop()
    {
        var streamGate = new TaskCompletionSource<StreamResponse?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var streamEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var streamCalls = 0;

        var client = new Mock<IIggyClient>();
        client.Setup(c => c.State).Returns(ConnectionState.Authenticated);
        client.Setup(c => c.ConnectAsync(It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        client.Setup(c => c.GetStreamByIdAsync(StreamId, It.IsAny<CancellationToken>()))
            .Returns(() =>
            {
                Interlocked.Increment(ref streamCalls);
                streamEntered.TrySetResult();
                return streamGate.Task;
            });
        client.Setup(c => c.GetTopicByIdAsync(StreamId, TopicId, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new TopicResponse
            {
                Id = 1,
                Name = "topic",
                CreatedAt = default,
                Size = 0,
                MessagesCount = 0,
                PartitionsCount = 1
            });

        var config = new IggyPublisherConfig
        {
            StreamId = StreamId,
            TopicId = TopicId,
            EnableBackgroundSending = true,
            BackgroundFlushInterval = TimeSpan.FromMilliseconds(20),
            BackgroundBatchSize = 10,
            BackgroundQueueCapacity = 100
        };

        await using var publisher = new IggyPublisher(client.Object, config, NullLogger<IggyPublisher>.Instance);
        var initTasks = Enumerable.Range(0, 4)
            .Select(_ => publisher.InitAsync(TestContext.Current.CancellationToken))
            .ToArray();

        await streamEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.All(initTasks, task => Assert.False(task.IsCompleted));
        streamGate.SetResult(new StreamResponse
        {
            Id = 1,
            Name = "stream",
            Size = 0,
            CreatedAt = default,
            MessagesCount = 0,
            TopicsCount = 1
        });
        await Task.WhenAll(initTasks).WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(1, Volatile.Read(ref streamCalls));
        Assert.Equal(1, publisher.BackgroundStartCount);
    }

    private sealed class StringSerializer : ISerializer<string>
    {
        public void Serialize(string data, IBufferWriter<byte> writer)
        {
            writer.Write(Encoding.UTF8.GetBytes(data));
        }
    }
}
