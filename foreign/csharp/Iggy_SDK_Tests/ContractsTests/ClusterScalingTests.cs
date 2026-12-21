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
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Mappers;
using Apache.Iggy.Tests.VsrTests;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging.Abstractions;

namespace Apache.Iggy.Tests.ContractsTests;

public sealed class ClusterScalingTests
{
    private const ulong Revision = 9_007_199_254_740_993;
    private const ulong HighBit = 1UL << 63;
    private static readonly UInt128 Id = new(0xfedcba9876543210, 0x0123456789abcdef);
    private static readonly JsonElement Fixture = JsonSerializer.Deserialize<JsonElement>(
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "cluster_scaling.json")));

    private static readonly JsonSerializerOptions Json = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.SnakeCaseLower) }
    };

    [Fact]
    public void given_join_grant_vectors_when_deriving_should_bind_the_secret_to_the_full_cluster_id()
    {
        var grants = Fixture.GetProperty("join_grant");
        var secret = Hex(grants, "secret");
        foreach (var vector in grants.GetProperty("cases").EnumerateArray())
        {
            var id = UInt128.Parse(vector.GetProperty("cluster_id_hex").GetString()!,
                NumberStyles.HexNumber, CultureInfo.InvariantCulture);
            Assert.Equal(vector.GetProperty("verifier_hex").GetString(), JoinGrant.DeriveJoinGrantVerifier(id, secret));
        }
        Assert.Throws<ArgumentException>(() => JoinGrant.DeriveJoinGrantVerifier(Id, secret[..31]));
        var generated = JoinGrant.GenerateSecret();
        Assert.Equal("JoinGrantSecret(<redacted>)", generated.ToString());
        Assert.Equal("{}", JsonSerializer.Serialize(generated));
        Assert.Matches("^[0-9a-f]{64}$", generated.ExposeHex());
        Assert.Equal(JoinGrant.DeriveJoinGrantVerifier(Id, Convert.FromHexString(generated.ExposeHex())),
            JoinGrant.DeriveJoinGrantVerifier(Id, generated));
        Assert.NotEqual(UInt128.Zero, ClusterRequest.NewRequestId());
    }

    [Fact]
    public void given_the_protocol_vectors_when_mapping_routes_should_require_the_negotiated_layout()
    {
        var protocol = Fixture.GetProperty("protocol");
        var commands = protocol.GetProperty("commands");
        Assert.Equal(LoginRegister.PROTOCOL_VERSION_MIN, protocol.GetProperty("min").GetUInt32());
        Assert.Equal(LoginRegister.PLACEMENT_STATUS_PROTOCOL, protocol.GetProperty("placement").GetUInt32());
        Assert.Equal(LoginRegister.PROTOCOL_VERSION, protocol.GetProperty("activation").GetUInt32());
        Assert.Equal(LoginRegister.ROUTES_BY_EPOCH, protocol.GetProperty("routes_by_epoch_bit").GetUInt32());
        Assert.Equal(CommandCodes.GET_PARTITION_ROUTE_CODE, commands.GetProperty("legacy_route").GetInt32());
        Assert.Equal(CommandCodes.GET_PARTITION_EPOCH_ROUTE_CODE, commands.GetProperty("epoch_route").GetInt32());
        Assert.Equal(CommandCodes.GET_CLUSTER_MEMBERS_CODE, commands.GetProperty("cluster_members").GetInt32());
        Assert.Equal(CommandCodes.GET_CLUSTER_OPERATION_CODE, commands.GetProperty("cluster_operation").GetInt32());
        Assert.Equal(CommandCodes.MANAGE_CLUSTER_CODE, commands.GetProperty("manage_cluster").GetInt32());
        Assert.Equal(CommandCodes.ATTEST_MIGRATION_CODE, commands.GetProperty("attest_migration").GetInt32());
        Assert.Equal(CommandCodes.IMPORT_PARTITION_CODE, commands.GetProperty("import_partition").GetInt32());
        Assert.Equal(VsrOperation.ManageCluster, VsrOperations.ForCode(702));
        Assert.False(VsrOperations.IsReplaySafeRead(702, []));
        foreach (var code in new[] { 105, 110, 700, 701 })
        {
            Assert.True(VsrOperations.IsReplaySafeRead(code, []));
        }

        var routes = Fixture.GetProperty("routes");
        var legacy = Hex(routes, "legacy_105");
        var epoch = Hex(routes, "epoch_110");
        Assert.Equal(new PartitionRoute(Revision, HighBit, 7, 16, 31), BinaryMapper.MapPartitionRoute(legacy));
        Assert.Equal(new PartitionRoute(Revision, HighBit, 0, 16, 31, ulong.MaxValue),
            BinaryMapper.MapPartitionRoute(epoch, true));
        Assert.Throws<MalformedResponseException>(() => BinaryMapper.MapPartitionRoute(epoch));
        Assert.Throws<MalformedResponseException>(() => BinaryMapper.MapPartitionRoute(legacy, true));
    }

    [Fact]
    public void given_members_and_selectors_when_encoding_should_preserve_each_page_and_identity()
    {
        var members = Fixture.GetProperty("members");
        var page = new PageQuery();
        Assert.Equal(Hex(members, "request"), ClusterContracts.GetMembers(page));
        var payload = Hex(members, "response");
        AssertJson(members.GetProperty("http_json"), ClusterMapper.Members(payload));
        Assert.Throws<MalformedResponseException>(() => ClusterMapper.Members(payload[..^1]));
        var selectors = Fixture.GetProperty("operations").GetProperty("selectors");
        Assert.Equal(Hex(selectors, "active"), ClusterContracts.GetOperation(ClusterOperationSelector.Active, page));
        Assert.Equal(Hex(selectors, "operation"),
            ClusterContracts.GetOperation(new ClusterOperationSelector.Operation(Revision), page));
        Assert.Equal(Hex(selectors, "request"),
            ClusterContracts.GetOperation(new ClusterOperationSelector.Request(Id), page));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ClusterContracts.GetOperation(new ClusterOperationSelector.Request(0), page));
    }

    [Fact]
    public void given_a_store_blocker_when_reading_the_reason_should_distinguish_offset_zero_from_an_unverified_root()
    {
        Assert.Equal(PartitionStoreBlockerKind.UnverifiedRoot, new PartitionStoreBlocker(null).Kind);
        Assert.Equal(PartitionStoreBlockerKind.UnreadableSegment, new PartitionStoreBlocker(0).Kind);
    }

    [Theory]
    [InlineData("admission", 3)]
    [InlineData("admission", 5)]
    [InlineData("evacuation_removed", 4)]
    [InlineData("evacuation_removed", 5)]
    [InlineData("maintenance_assessed", 4)]
    [InlineData("metadata_transition", 4)]
    [InlineData("activation_nonempty", 5)]
    public void given_operation_status_when_decoding_should_match_the_http_shape(string name, int patch)
    {
        var operations = Fixture.GetProperty("operations");
        var bytes = Hex(operations, $"{name}_0_12_{patch}");
        var protocol = (12u << 10) | (uint)patch | (patch > 3 ? LoginRegister.ROUTES_BY_EPOCH : 0);
        var status = ClusterMapper.Operation(bytes, protocol);
        var expected = operations.GetProperty($"{name}_http_json");
        AssertJson(expected, status);
        AssertJson(expected, expected.Deserialize<ClusterOperation>(Json)!);
        Assert.Throws<MalformedResponseException>(() => ClusterMapper.Operation(bytes[..^1], protocol));
        Assert.Throws<MalformedResponseException>(() => ClusterMapper.Operation([.. bytes, 0], protocol));
        if (patch > 3)
        {
            Assert.Throws<MalformedResponseException>(() =>
                ClusterMapper.Operation(bytes, LoginRegister.PROTOCOL_VERSION_MIN));
        }
        if (status.Activation is not null)
        {
            Assert.Throws<MalformedResponseException>(() =>
                ClusterMapper.Operation(bytes, LoginRegister.PLACEMENT_STATUS_PROTOCOL));
            bytes[^1] = 1;
            Assert.Throws<MalformedResponseException>(() => ClusterMapper.Operation(bytes, protocol));
        }
    }

    [Fact]
    public void given_migration_status_when_decoding_should_refuse_binary_and_read_http_as_an_unknown_kind()
    {
        var operations = Fixture.GetProperty("operations");
        var migrations = operations.EnumerateObject().Where(vector => vector.Name.StartsWith("migration_",
            StringComparison.Ordinal)).ToList();
        var binary = migrations.Where(vector => vector.Name.EndsWith("_hex", StringComparison.Ordinal)).ToList();
        Assert.Equal(11, binary.Count);
        foreach (var vector in binary)
        {
            var bytes = Convert.FromHexString(vector.Value.GetString()!);
            foreach (var protocol in new[] { LoginRegister.PROTOCOL_VERSION | LoginRegister.ROUTES_BY_EPOCH,
                         Fixture.GetProperty("protocol").GetProperty("migration").GetUInt32() })
            {
                Assert.Throws<MalformedResponseException>(() => ClusterMapper.Operation(bytes, protocol));
            }
        }
        var unknownKind = Hex(operations, "admission_0_12_5");
        unknownKind[24] = 0;
        Assert.Throws<MalformedResponseException>(() =>
            ClusterMapper.Operation(unknownKind, LoginRegister.PROTOCOL_VERSION));

        var http = migrations.Where(vector => vector.Name.EndsWith("_http_json", StringComparison.Ordinal)).ToList();
        Assert.Equal(10, http.Count);
        foreach (var vector in http)
        {
            var status = vector.Value.Deserialize<ClusterOperation>(Json)!;
            Assert.Equal(ClusterOperationKind.Unknown, status.Kind);
            Assert.Equal(vector.Value.GetProperty("state").GetString(),
                JsonNamingPolicy.SnakeCaseLower.ConvertName(status.State.ToString()));
            Assert.Equal(vector.Value.GetProperty("operation_id").GetUInt64(), status.OperationId);
            Assert.True(status.OperationId > Revision);
            Assert.Equal(Id, status.RequestId);
            Assert.Null(status.Placement);
            Assert.Null(status.Metadata);
            Assert.Null(status.Activation);
            Assert.Empty(status.Groups.Items);
        }
    }

    [Fact]
    public void given_cluster_actions_when_encoding_should_preserve_order_and_unsigned_values()
    {
        var vectors = Fixture.GetProperty("mutations");
        var verifier = Fixture.GetProperty("join_grant").GetProperty("cases")[1].GetProperty("verifier_hex").GetString()!;
        var endpoint = new ClusterNodeEndpoint("joiner-31", "10.0.0.31", 8090, 8080, 3000, 8092, 8091);
        var admission = new AdmitClusterNode(Id, Revision, 31, endpoint, "rack-z", verifier, 1_700_000_060_000_000);
        Assert.DoesNotContain(verifier, admission.ToString());
        Check("admit", admission);
        Check("cancel", new CancelClusterOperation(Id, Revision, HighBit));
        Check("move_partition", new MoveClusterPartition(Id, Revision, 3, 4, 5, [31, 1, 2], 31));
        Check("evacuate", new EvacuateClusterNode(Id, Revision, 2));
        Check("redistribute", new RedistributeClusterNodes(Id, Revision, [3, 31]));
        Check("redistribute_all_slots", new RedistributeClusterNodes(Id, Revision, Enumerable.Range(0, 32).Select(slot => (byte)slot).ToArray()));
        Check("replace", new ReplaceClusterNode(Id, Revision, 2, 31));
        Check("maintain", new MaintainClusterNode(Id, Revision, 1));
        Check("promote_voters", new PromoteMetadataVoters(Id, Revision, [31, 4], 31));
        Check("remove_voter", new RemoveMetadataVoter(Id, Revision, 2, 0));
        Check("activate_release", new ActivateRelease(Id, Revision, 1, 2));
        var bytes = Hex(vectors, "response");
        AssertJson(vectors.GetProperty("response_http_json"), ClusterMapper.Mutation(bytes));
        bytes[^1] = 2;
        Assert.Throws<MalformedResponseException>(() => ClusterMapper.Mutation(bytes));
        Assert.Throws<ArgumentException>(() => ClusterContracts.Manage(admission with { GrantVerifier = "ff" }));
        Assert.Throws<ArgumentOutOfRangeException>(() => ClusterContracts.Manage(new MaintainClusterNode(Id, 0, 32)));
        Assert.Throws<ArgumentOutOfRangeException>(() => ClusterContracts.Manage(new PromoteMetadataVoters(Id, 0, [], 0)));

        void Check(string name, ClusterRequest request) =>
            Assert.Equal(Hex(vectors, name), ClusterContracts.Manage(request));
    }

    [Fact]
    public async Task given_a_backup_maintenance_reply_when_reading_status_should_refresh_and_retry_on_the_primary()
    {
        const int observerRoleOffset = 89;
        var primary = Hex(Fixture.GetProperty("operations"), "maintenance_assessed_0_12_4");
        var backup = primary.ToArray();
        backup[observerRoleOffset] = (byte)ClusterObserverRole.Backup;
        var rosters = 0;
        var statuses = 0;
        using var node = new MockNode();
        node.Serve(request =>
        {
            if (request.Operation == MockFrames.OPERATION_REGISTER)
            {
                return MockFrames.Reply(request.Operation, MockFrames.RegisterBody(128, LoginRegister.PROTOCOL_VERSION));
            }
            if (request.Code == MockFrames.GET_CLUSTER_METADATA_CODE)
            {
                Interlocked.Increment(ref rosters);
                return MockFrames.StandaloneRoster(node.Port);
            }
            return request.Code switch
            {
                MockFrames.BIND_SESSION_CODE => MockFrames.Reply(MockFrames.OPERATION_NON_REPLICATED,
                    MockFrames.RegisterBody(128, LoginRegister.PROTOCOL_VERSION)[4..]),
                CommandCodes.GET_CLUSTER_OPERATION_CODE => MockFrames.Reply(MockFrames.OPERATION_NON_REPLICATED,
                    Interlocked.Increment(ref statuses) == 1 ? backup : primary),
                _ => MockFrames.Answer(request)
            };
        });
        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp
        }, NullLoggerFactory.Instance);
        var token = TestContext.Current.CancellationToken;
        await client.ConnectAsync(token);
        await client.LoginUserAsync("user", "secret", token);
        var initial = rosters;
        var status = await client.GetClusterOperationAsync(ClusterOperationSelector.Active, token: token);
        Assert.Equal(ClusterObserverRole.Primary, status.Observation.ObserverRole);
        Assert.True(status.Placement?.Stop?.Safe);
        Assert.Equal(2, statuses);
        Assert.Equal(initial + 1, rosters);
    }

    [Fact]
    public async Task given_tcp_cluster_requests_when_sent_should_decode_the_negotiated_page_and_mutation_receipts()
    {
        var members = Fixture.GetProperty("members");
        var operations = Fixture.GetProperty("operations");
        var mutations = Fixture.GetProperty("mutations");
        var writes = new ConcurrentQueue<MockRequest>();
        using var node = new MockNode();
        node.Serve(request =>
        {
            if (request.Operation == (byte)VsrOperation.ManageCluster)
            {
                writes.Enqueue(request);
                return MockFrames.Reply((byte)VsrOperation.ManageClusterResolved, [0, 0, 0, 0, .. Hex(mutations, "response")]);
            }
            if (request.Operation == MockFrames.OPERATION_REGISTER)
            {
                return MockFrames.Reply(request.Operation, MockFrames.RegisterBody(128, LoginRegister.PROTOCOL_VERSION));
            }
            return request.Code switch
            {
                MockFrames.BIND_SESSION_CODE => MockFrames.Reply(MockFrames.OPERATION_NON_REPLICATED,
                    MockFrames.RegisterBody(128, LoginRegister.PROTOCOL_VERSION)[4..]),
                MockFrames.GET_CLUSTER_METADATA_CODE => MockFrames.StandaloneRoster(node.Port),
                CommandCodes.GET_CLUSTER_MEMBERS_CODE => MockFrames.Reply(MockFrames.OPERATION_NON_REPLICATED, Hex(members, "response")),
                CommandCodes.GET_CLUSTER_OPERATION_CODE => MockFrames.Reply(MockFrames.OPERATION_NON_REPLICATED, Hex(operations, "activation_nonempty_0_12_5")),
                _ => MockFrames.Answer(request)
            };
        });
        using var client = new TcpMessageStream(new IggyClientConfigurator
        {
            BaseAddress = $"127.0.0.1:{node.Port}",
            Protocol = Protocol.Tcp
        }, NullLoggerFactory.Instance);
        var token = TestContext.Current.CancellationToken;
        await client.ConnectAsync(token);
        await client.LoginUserAsync("user", "secret", token);
        AssertJson(members.GetProperty("http_json"), await client.GetClusterMembersPageAsync(token: token));
        var operation = await client.GetClusterOperationAsync(ClusterOperationSelector.Active, token: token);
        AssertJson(operations.GetProperty("activation_nonempty_http_json"), operation);

        var verifier = Fixture.GetProperty("join_grant").GetProperty("cases")[1].GetProperty("verifier_hex").GetString()!;
        var endpoint = new ClusterNodeEndpoint("joiner-31", "10.0.0.31", 8090, 8080, 3000, 8092, 8091);
        var admission = new AdmitClusterNode(Id, Revision, 31, endpoint, "rack-z", verifier, 1_700_000_060_000_000);
        Check("admit", await client.AdmitClusterNodeAsync(admission, token));
        Check("cancel", await client.CancelClusterOperationAsync(new CancelClusterOperation(Id, Revision, HighBit), token));
        Check("move_partition", await client.MoveClusterPartitionAsync(new MoveClusterPartition(Id, Revision, 3, 4, 5, [31, 1, 2], 31), token));
        Check("evacuate", await client.EvacuateClusterNodeAsync(new EvacuateClusterNode(Id, Revision, 2), token));
        Check("redistribute", await client.RedistributeClusterNodesAsync(new RedistributeClusterNodes(Id, Revision, [3, 31]), token));
        Check("replace", await client.ReplaceClusterNodeAsync(new ReplaceClusterNode(Id, Revision, 2, 31), token));
        Check("maintain", await client.MaintainClusterNodeAsync(new MaintainClusterNode(Id, Revision, 1), token));
        Check("promote_voters", await client.PromoteMetadataVotersAsync(new PromoteMetadataVoters(Id, Revision, [31, 4], 31), token));
        Check("remove_voter", await client.RemoveMetadataVoterAsync(new RemoveMetadataVoter(Id, Revision, 2, 0), token));
        Check("activate_release", await client.ActivateReleaseAsync(new ActivateRelease(Id, Revision, 1, 2), token));
        Assert.Empty(writes);

        void Check(string name, ClusterMutation receipt)
        {
            Assert.True(writes.TryDequeue(out var frame));
            Assert.Equal(Hex(mutations, name), frame.Body);
            AssertJson(mutations.GetProperty("response_http_json"), receipt);
        }
    }

    [Fact]
    public async Task given_http_cluster_requests_when_sent_should_use_linearizable_reads_and_exact_mutation_bodies()
    {
        var handler = new ClusterHandler();
        using var client = new HttpMessageStream(new HttpClient(handler) { BaseAddress = new Uri("http://localhost") });
        var token = TestContext.Current.CancellationToken;
        var page = await client.GetClusterMembersPageAsync(token: token);
        Assert.Equal(Id, page.ClusterId);
        Assert.Equal(HighBit, page.Observation.ConfigurationEpoch);
        Assert.Contains("consistency=linearizable", handler.Path);
        var operation = await client.GetClusterOperationAsync(new ClusterOperationSelector.Request(Id),
            new PageQuery { Cursor = page.Members.Next, Limit = 1 }, token);
        Assert.StartsWith($"/cluster/operations/requests/{Id:x32}?", handler.Path);
        Assert.Contains($"cursor={page.Members.Next}", handler.Path);
        Assert.Contains("consistency=linearizable", handler.Path);
        Assert.Equal(2, operation.Groups.Items.Count);

        var receipt = await client.MoveClusterPartitionAsync(
            new MoveClusterPartition(Id, Revision, 3, 4, 5, [31, 1, 2], 31), token);
        Assert.Equal("/cluster/moves", handler.Path);
        Assert.Equal(ulong.MaxValue, receipt.OperationId);
        Assert.Equal(Id.ToString("x32"), handler.Body.GetProperty("request_id").GetString());
        Assert.Equal("[31,1,2]", handler.Body.GetProperty("target_nodes").GetRawText());
        await Assert.ThrowsAsync<ArgumentNullException>(() => client.CancelClusterOperationAsync(null!, token));
        await client.CancelClusterOperationAsync(new CancelClusterOperation(Id, HighBit, ulong.MaxValue), token);
        Assert.Equal($"/cluster/operations/{ulong.MaxValue}/cancel", handler.Path);
        Assert.False(handler.Body.TryGetProperty("operation_id", out _));
        Assert.Equal(HighBit, handler.Body.GetProperty("expected_revision").GetUInt64());
    }

    [Theory]
    [InlineData("migration_export_granted", ClusterOperationState.Completed)]
    [InlineData("migration_future_kind", ClusterOperationState.InProgress)]
    public async Task given_an_http_migration_status_when_reading_the_active_operation_should_report_an_unknown_kind(
        string name, ClusterOperationState state)
    {
        var handler = new ClusterHandler(name);
        using var client = new HttpMessageStream(new HttpClient(handler) { BaseAddress = new Uri("http://localhost") });
        var operation = await client.GetClusterOperationAsync(ClusterOperationSelector.Active,
            token: TestContext.Current.CancellationToken);
        Assert.StartsWith("/cluster/operations/active?", handler.Path);
        Assert.Equal(ClusterOperationKind.Unknown, operation.Kind);
        Assert.Equal(state, operation.State);
        Assert.Equal(Id, operation.RequestId);
    }

    private static byte[] Hex(JsonElement source, string key) =>
        Convert.FromHexString(source.GetProperty($"{key}_hex").GetString()!);

    private static void AssertJson<T>(JsonElement expected, T actual)
    {
        var value = JsonSerializer.SerializeToNode(actual, Json)!;
        if (value["groups"] is JsonObject groups && groups["next"] is null)
        {
            groups.Remove("next");
        }
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(expected.GetRawText()), value), value.ToJsonString());
    }

    private sealed class ClusterHandler(string operation = "activation_nonempty") : HttpMessageHandler
    {
        internal string Path { get; private set; } = "";
        internal JsonElement Body { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            Path = request.RequestUri!.PathAndQuery;
            if (request.Content is not null)
            {
                Body = JsonSerializer.Deserialize<JsonElement>(await request.Content.ReadAsStringAsync(token));
            }
            var json = request.Method == HttpMethod.Post
                ? Fixture.GetProperty("mutations").GetProperty("response_http_json")
                : Path.StartsWith("/cluster/members", StringComparison.Ordinal)
                    ? Fixture.GetProperty("members").GetProperty("http_json")
                    : Fixture.GetProperty("operations").GetProperty($"{operation}_http_json");
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent(json.GetRawText(), Encoding.UTF8, "application/json")
            };
        }
    }
}
