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

using System.Net;
using System.Text;
using System.Text.Json;
using Apache.Iggy.Contracts;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient.Implementations;

namespace Apache.Iggy.Tests.ClientTests;

public sealed class HttpClusterIdentityTests
{
    private const string MaxMinusTwoHex = "fffffffffffffffffffffffffffffffd";

    [Fact]
    public async Task given_a_cluster_with_an_origin_and_a_uid_when_reading_the_identity_should_get_its_route_and_decode_it()
    {
        var handler = new RecordingHandler(
            $$"""{"name":"iggy-cluster","geo_origin":"dc-a","cluster_uid":"{{MaxMinusTwoHex}}"}""");

        var identity = await Client(handler).GetClusterIdentityAsync(TestContext.Current.CancellationToken);

        var request = Assert.Single(handler.Requests);
        Assert.Equal(HttpMethod.Get, request.Method);
        Assert.Equal("/cluster/identity", request.PathAndQuery);
        Assert.Equal("iggy-cluster", identity.Name);
        Assert.Equal("dc-a", identity.GeoOrigin);
        Assert.Equal(UInt128.MaxValue - 2, identity.ClusterUid);
    }

    [Fact]
    public async Task given_a_cluster_without_origin_or_uid_when_reading_the_identity_should_read_both_as_null()
    {
        var handler = new RecordingHandler("""{"name":"iggy-cluster","geo_origin":null,"cluster_uid":null}""");

        var identity = await Client(handler).GetClusterIdentityAsync(TestContext.Current.CancellationToken);

        Assert.Equal("iggy-cluster", identity.Name);
        Assert.Null(identity.GeoOrigin);
        Assert.Null(identity.ClusterUid);
    }

    [Theory]
    [InlineData("\"7\"")]
    [InlineData("7")]
    [InlineData("\"+0000000000000000000000000000007\"")]
    [InlineData("\"FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFD\"")]
    public async Task given_a_uid_that_is_not_32_lowercase_hex_characters_when_reading_the_identity_should_refuse_it(
        string clusterUid)
    {
        var handler = new RecordingHandler(
            $$"""{"name":"iggy-cluster","geo_origin":null,"cluster_uid":{{clusterUid}}}""");

        await Assert.ThrowsAsync<JsonException>(() =>
            Client(handler).GetClusterIdentityAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task given_a_server_without_the_route_when_reading_the_identity_should_throw()
    {
        var handler = new RecordingHandler("""{"id":20,"code":"resource_not_found","reason":"Not found"}""")
        {
            StatusCode = HttpStatusCode.NotFound
        };

        await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() =>
            Client(handler).GetClusterIdentityAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public void given_an_identity_when_serializing_should_write_the_uid_as_32_lowercase_hex_characters()
    {
        var options = new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower };

        var json = JsonSerializer.Serialize(
            new ClusterIdentity { Name = "c", GeoOrigin = "dc", ClusterUid = 0x0102 }, options);

        Assert.Equal("""{"name":"c","geo_origin":"dc","cluster_uid":"00000000000000000000000000000102"}""", json);
    }

    private static HttpMessageStream Client(RecordingHandler handler)
    {
        return new HttpMessageStream(new HttpClient(handler) { BaseAddress = new Uri("http://localhost") });
    }

    private sealed class RecordingHandler(string json) : HttpMessageHandler
    {
        internal HttpStatusCode StatusCode { get; init; } = HttpStatusCode.OK;

        internal List<(HttpMethod Method, string PathAndQuery)> Requests { get; } = [];

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
            CancellationToken cancellationToken)
        {
            Requests.Add((request.Method, request.RequestUri!.PathAndQuery));
            return Task.FromResult(new HttpResponseMessage(StatusCode)
            {
                RequestMessage = request,
                Content = new StringContent(json, Encoding.UTF8, "application/json")
            });
        }
    }
}
