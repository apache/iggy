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
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Headers;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Kinds;
using Apache.Iggy.Messages;

namespace Apache.Iggy.Tests.ClientTests;

/// <summary>
///     A message with a 0-byte payload is valid. Over HTTP its payload is an empty base64 string in both directions.
/// </summary>
public sealed class HttpEmptyPayloadTests
{
    private const uint PartitionId = 0;
    private static readonly Identifier Stream = Identifier.Numeric(1);
    private static readonly Identifier Topic = Identifier.Numeric(2);
    private static readonly string HeaderKeyBase64 = Convert.ToBase64String("kind"u8);
    private static readonly string HeaderValueBase64 = Convert.ToBase64String("tombstone"u8);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task given_an_empty_payload_when_sending_should_send_an_empty_base64_payload(bool withUserHeaders)
    {
        var handler = new MessagesHandler();
        var message = new Message(new UInt128(0, 7), ReadOnlyMemory<byte>.Empty,
            withUserHeaders ? UserHeaders() : null);

        await Client(handler).SendMessagesAsync(Stream, Topic, Partitioning.PartitionId(PartitionId), [message],
            TestContext.Current.CancellationToken);

        using var body = JsonDocument.Parse(Assert.Single(handler.SendBodies));
        var sent = Assert.Single(body.RootElement.GetProperty("messages").EnumerateArray());
        Assert.Equal("7", sent.GetProperty("id").GetString());
        Assert.Equal(string.Empty, sent.GetProperty("payload").GetString());
        var userHeaders = sent.GetProperty("user_headers");
        if (withUserHeaders)
        {
            var entry = Assert.Single(userHeaders.EnumerateArray());
            Assert.Equal(HeaderKeyBase64, entry.GetProperty("key").GetProperty("value").GetString());
            Assert.Equal(HeaderValueBase64, entry.GetProperty("value").GetProperty("value").GetString());
        }
        else
        {
            Assert.Equal(JsonValueKind.Null, userHeaders.ValueKind);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task given_an_empty_polled_payload_when_polling_should_return_it_with_payload_length_0(
        bool withUserHeaders)
    {
        var handler = new MessagesHandler { PollReply = PollReplyJson(withUserHeaders) };

        var polled = await Client(handler).PollMessagesAsync(Stream, Topic, PartitionId, Consumer.New(1),
            PollingStrategy.Offset(0), 10, false, TestContext.Current.CancellationToken);

        var message = Assert.Single(polled.Messages);
        Assert.Equal(new UInt128(0, 7), message.Header.Id);
        Assert.Empty(message.Payload);
        Assert.Equal(0, message.Header.PayloadLength);
        if (withUserHeaders)
        {
            Assert.Equal("tombstone", message.UserHeaders![HeaderKey.FromString("kind")].ToString());
        }
        else
        {
            Assert.Null(message.UserHeaders);
        }
    }

    private static HttpMessageStream Client(MessagesHandler handler)
    {
        return new HttpMessageStream(new HttpClient(handler) { BaseAddress = new Uri("http://localhost") });
    }

    private static Dictionary<HeaderKey, HeaderValue> UserHeaders()
    {
        return new Dictionary<HeaderKey, HeaderValue>
        {
            [HeaderKey.FromString("kind")] = HeaderValue.FromString("tombstone")
        };
    }

    /// <summary>
    ///     The server sends an empty header list, not null, for a message without user headers.
    /// </summary>
    private static string PollReplyJson(bool withUserHeaders)
    {
        var userHeadersLength = withUserHeaders ? TcpContracts.HeadersByteLength(UserHeaders()) : 0;
        var userHeaders = withUserHeaders
            ? $$"""
                [
                  {
                    "key": { "kind": "string", "value": "{{HeaderKeyBase64}}" },
                    "value": { "kind": "string", "value": "{{HeaderValueBase64}}" }
                  }
                ]
                """
            : "[]";

        return $$"""
                 {
                   "partition_id": 0,
                   "current_offset": 0,
                   "messages": [
                     {
                       "header": {
                         "checksum": 0, "id": 7, "offset": 0, "timestamp": 0, "origin_timestamp": 0,
                         "user_headers_length": {{userHeadersLength}}, "payload_length": 0, "reserved": 0
                       },
                       "payload": "",
                       "user_headers": {{userHeaders}}
                     }
                   ]
                 }
                 """;
    }

    /// <summary>
    ///     Serves the topic details of stream 1, topic 2, records each send body, and answers every poll with
    ///     <see cref="PollReply" />.
    /// </summary>
    private sealed class MessagesHandler : HttpMessageHandler
    {
        private const string TopicJson = """
                                         {
                                           "id": 2,
                                           "created_at": 1750000000000000,
                                           "name": "topic",
                                           "size": "0 B",
                                           "message_expiry": 0,
                                           "compression_algorithm": "none",
                                           "max_topic_size": 0,
                                           "messages_count": 0,
                                           "partitions_count": 1,
                                           "partitions": [
                                             {
                                               "id": 0,
                                               "created_at": 1750000000000000,
                                               "segments_count": 1,
                                               "current_offset": 0,
                                               "size": "0 B",
                                               "messages_count": 0,
                                               "context": { "incarnation": 17, "owner_generation": 9, "metadata_op": 52 }
                                             }
                                           ]
                                         }
                                         """;

        internal List<string> SendBodies { get; } = [];

        internal string PollReply { get; init; } = """{"partition_id":0,"current_offset":0,"messages":[]}""";

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
            CancellationToken ct)
        {
            var path = request.RequestUri!.AbsolutePath;
            if (request.Method == HttpMethod.Get && path == "/streams/1/topics/2")
            {
                return Json(request, TopicJson);
            }

            if (request.Method == HttpMethod.Post && path == "/streams/1/topics/2/messages")
            {
                SendBodies.Add(await request.Content!.ReadAsStringAsync(ct));
                return Json(request, """{"confirmations":[]}""");
            }

            if (request.Method == HttpMethod.Get && path == "/streams/1/topics/2/messages")
            {
                return Json(request, PollReply);
            }

            return new HttpResponseMessage(HttpStatusCode.NotFound) { RequestMessage = request };
        }

        private static HttpResponseMessage Json(HttpRequestMessage request, string json)
        {
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                RequestMessage = request,
                Content = new StringContent(json, Encoding.UTF8, "application/json")
            };
        }
    }
}
