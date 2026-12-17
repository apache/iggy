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

using System.Collections.Concurrent;
using Apache.Iggy.Configuration;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging.Abstractions;
using static Apache.Iggy.Tests.VsrTests.MockFrames;

namespace Apache.Iggy.Tests.VsrTests;

/// <summary>GetClusterIdentity (code 19): an empty request that any node answers without replication.</summary>
public sealed class GetClusterIdentityTests
{
    /// <summary>What the Rust encoder writes for the name "c", the origin "dc" and the uid 0x0102.</summary>
    private static readonly byte[] GoldenReply =
        [1, 0, 0, 0, (byte)'c', 2, 0, 0, 0, (byte)'d', (byte)'c', 1, 2, 1, .. new byte[14]];

    [Fact]
    public async Task given_a_signed_in_client_when_reading_the_identity_should_send_an_empty_non_replicated_read()
    {
        var reads = new ConcurrentQueue<MockRequest>();
        using var node = new MockNode();
        node.Serve(request =>
        {
            if (request.Code == CommandCodes.GET_CLUSTER_IDENTITY_CODE)
            {
                reads.Enqueue(request);
                return Reply(OPERATION_NON_REPLICATED, GoldenReply);
            }

            return request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request);
        });
        using var client = await SignedInAsync(node);

        var identity = await client.GetClusterIdentityAsync(TestContext.Current.CancellationToken);

        var read = Assert.Single(reads);
        Assert.Equal(OPERATION_NON_REPLICATED, read.Operation);
        Assert.Empty(read.Body);
        Assert.Equal("c", identity.Name);
        Assert.Equal("dc", identity.GeoOrigin);
        Assert.Equal((UInt128)0x0102, identity.ClusterUid);
    }

    [Fact]
    public async Task given_an_empty_reply_when_reading_the_identity_should_refuse_it()
    {
        using var node = new MockNode();
        node.Serve(request => request.Code == GET_CLUSTER_METADATA_CODE ? StandaloneRoster(node.Port) : Answer(request));
        using var client = await SignedInAsync(node);

        await Assert.ThrowsAsync<MalformedResponseException>(() =>
            client.GetClusterIdentityAsync(TestContext.Current.CancellationToken));
    }

    /// <summary>The read leaves nothing on the server, so a lost connection may send it again.</summary>
    [Fact]
    public void given_the_identity_read_when_classifying_should_be_a_non_replicated_read_safe_to_replay()
    {
        Assert.Equal(VsrOperation.NonReplicated, VsrOperations.ForCode(CommandCodes.GET_CLUSTER_IDENTITY_CODE));
        Assert.True(VsrOperations.IsReplaySafeRead(CommandCodes.GET_CLUSTER_IDENTITY_CODE, []));
    }

    private static async Task<TcpMessageStream> SignedInAsync(MockNode node)
    {
        var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp
        }, NullLoggerFactory.Instance);
        await client.ConnectAsync(TestContext.Current.CancellationToken);
        await client.LoginUserAsync("user", "secret", TestContext.Current.CancellationToken);
        return client;
    }
}
