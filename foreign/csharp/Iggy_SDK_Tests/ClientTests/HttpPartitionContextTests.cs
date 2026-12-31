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
using Apache.Iggy.Contracts;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.IggyClient.Implementations;
using Apache.Iggy.Kinds;
using Apache.Iggy.Messages;
using Apache.Iggy.Vsr;

namespace Apache.Iggy.Tests.ClientTests;

/// <summary>
///     HTTP sends carry the context the topic details report for their partition, so a send never lands on an
///     incarnation of the partition that replaced the one the client knows.
/// </summary>
public sealed class HttpPartitionContextTests
{
    private const uint PartitionId = 1;
    private static readonly PartitionContext Original = new(17, 9, 52);
    private static readonly PartitionContext Recreated = new(18, 9, 60);

    [Fact]
    public async Task given_topic_details_with_a_context_when_sending_should_send_it_and_read_the_topic_once()
    {
        var handler = new TopicHandler(Original);
        var client = Client(handler);

        await SendAsync(client);
        await SendAsync(client);

        Assert.Equal(1, handler.TopicReads);
        Assert.Equal(2, handler.SendBodies.Count);
        Assert.All(handler.SendBodies, body => Assert.Contains(ContextJson(Original), body));
    }

    [Fact]
    public async Task given_a_history_refusal_when_sending_should_send_once_more_under_a_fresh_context()
    {
        var handler = new TopicHandler(Original, Recreated);
        handler.SendStatuses.Enqueue(HttpStatusCode.BadRequest);
        var client = Client(handler);

        await SendAsync(client);

        Assert.Equal(2, handler.TopicReads);
        Assert.Equal(2, handler.SendBodies.Count);
        Assert.Contains(ContextJson(Recreated), handler.SendBodies[1]);
        Assert.NotNull(handler.SendDeadlines[0]);
        Assert.Equal(handler.SendDeadlines[0], handler.SendDeadlines[1]);
    }

    [Fact]
    public async Task given_a_balanced_send_when_topic_recreated_with_error_87_should_re_resolve_partition_and_succeed()
    {
        var handler = new TopicHandler(Original, Recreated);
        handler.SendStatuses.Enqueue(HttpStatusCode.BadRequest);
        var client = Client(handler);

        await client.SendMessagesAsync(Identifier.Numeric(1), Identifier.Numeric(2), Partitioning.None(),
            [new Message(Guid.NewGuid(), "payload"u8.ToArray())], TestContext.Current.CancellationToken);

        Assert.Equal(2, handler.TopicReads);
        Assert.Equal(2, handler.SendBodies.Count);
        Assert.Contains(ContextJson(Recreated), handler.SendBodies[1]);
    }

    [Fact]
    public async Task given_a_silent_server_when_sending_over_http_should_enforce_send_write_timeout_as_unknown()
    {
        var handler = new StalledWriteHandler();
        using var httpClient = new HttpClient(new TransientHttpRetryHandler(handler))
        {
            BaseAddress = new Uri("http://localhost"),
            Timeout = TimeSpan.FromSeconds(640)
        };
        var client = new HttpMessageStream(httpClient) { WriteTimeout = TimeSpan.FromMilliseconds(150) };

        await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => SendAsync(client));
    }

    [Theory]
    [InlineData("send")]
    [InlineData("store")]
    [InlineData("delete")]
    public async Task given_an_http_write_when_canceled_in_flight_or_during_backoff_should_distinguish_unknown_from_canceled(
        string operation)
    {
        Task WriteAsync(HttpMessageStream client, CancellationToken token) => operation switch
        {
            "store" => client.StoreOffsetAsync(Consumer.New(1), Identifier.Numeric(1), Identifier.Numeric(2), 100,
                PartitionId, Original, token),
            "delete" => client.DeleteOffsetAsync(Consumer.New(1), Identifier.Numeric(1), Identifier.Numeric(2),
                PartitionId, token),
            _ => client.SendMessagesAsync(Identifier.Numeric(1), Identifier.Numeric(2),
                Partitioning.PartitionId(PartitionId), [new Message(Guid.NewGuid(), "payload"u8.ToArray())], token)
        };

        var wireEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wireHandler = new StalledWriteHandler { OnWrite = () => wireEntered.TrySetResult() };
        using var wireHttp = new HttpClient(new TransientHttpRetryHandler(wireHandler))
        {
            BaseAddress = new Uri("http://localhost")
        };
        var wireClient = new HttpMessageStream(wireHttp);
        using var wireCancel = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var wireTask = WriteAsync(wireClient, wireCancel.Token);
        await wireEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        await wireCancel.CancelAsync();
        await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => wireTask);

        var backoffEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var backoffHandler = new StalledWriteHandler
        {
            WriteStatus = HttpStatusCode.ServiceUnavailable,
            RetryAfter = TimeSpan.FromSeconds(10),
            OnWrite = () => backoffEntered.TrySetResult()
        };
        using var backoffHttp = new HttpClient(new TransientHttpRetryHandler(backoffHandler))
        {
            BaseAddress = new Uri("http://localhost")
        };
        var backoffClient = new HttpMessageStream(backoffHttp);
        using var backoffCancel = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var backoffTask = WriteAsync(backoffClient, backoffCancel.Token);
        await backoffEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
        Assert.False(backoffTask.IsCompleted);
        await backoffCancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => backoffTask);
    }

    private sealed class StalledWriteHandler : HttpMessageHandler
    {
        internal HttpStatusCode? WriteStatus { get; init; }
        internal TimeSpan? RetryAfter { get; init; }
        internal Action? OnWrite { get; init; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            if (request.Method == HttpMethod.Get)
            {
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    RequestMessage = request,
                    Content = new StringContent(
                        """{"id":2,"created_at":0,"name":"topic","size":0,"message_expiry":0,"compression_algorithm":1,"max_topic_size":0,"replication_factor":1,"messages_count":0,"partitions_count":2,"partitions":[{"id":0,"created_at":0,"segments_count":0,"current_offset":0,"size":0,"messages_count":0,"context":{"incarnation":17,"owner_generation":9,"metadata_op":52}},{"id":1,"created_at":0,"segments_count":0,"current_offset":0,"size":0,"messages_count":0,"context":{"incarnation":17,"owner_generation":9,"metadata_op":52}}]}""",
                        Encoding.UTF8, "application/json")
                };
            }

            OnWrite?.Invoke();
            if (WriteStatus is { } status)
            {
                var refusal = new HttpResponseMessage(status) { RequestMessage = request };
                if (RetryAfter is { } retryAfter)
                {
                    refusal.Headers.RetryAfter = new System.Net.Http.Headers.RetryConditionHeaderValue(retryAfter);
                }

                return refusal;
            }

            await Task.Delay(Timeout.Infinite, ct);
            return new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = request };
        }
    }

    /// <summary>
    ///     A proxy can answer 507 after the server stored the send, so only error 4109 proves that the partition
    ///     committed nothing.
    /// </summary>
    [Theory]
    [InlineData("<html><body>507 Insufficient Storage</body></html>")]
    [InlineData("")]
    [InlineData("""{"id":58,"code":"transient_not_accepted","reason":"The request was not accepted"}""")]
    [InlineData("""{"id":87,"code":"history_unavailable","reason":"replaced"}""")]
    [InlineData("""{"id":57,"id":4109,"code":"free_space_reserve_reached"}""")]
    [InlineData("""{"id":4109,"code":"other"}""")]
    public async Task given_a_507_without_error_4109_when_sending_should_report_an_unknown_outcome(string body)
    {
        var handler = new TopicHandler(Original) { SendRefusal = body };
        handler.SendStatuses.Enqueue(HttpStatusCode.InsufficientStorage);
        var client = Client(handler);

        await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => SendAsync(client));
        Assert.Single(handler.SendBodies);
    }

    /// <summary>A proxy can name a charset that .NET does not know, and its body proves nothing either.</summary>
    [Fact]
    public async Task given_a_507_with_an_unknown_charset_when_sending_should_report_an_unknown_outcome()
    {
        var handler = new TopicHandler(Original)
        {
            SendRefusal = "<html><body>507 Insufficient Storage</body></html>",
            SendRefusalCharSet = "x-unknown"
        };
        handler.SendStatuses.Enqueue(HttpStatusCode.InsufficientStorage);
        var client = Client(handler);

        await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => SendAsync(client));
        Assert.Single(handler.SendBodies);
    }

    /// <summary>The server refuses a replaced incarnation with a 400, so a 5xx with its error proves nothing.</summary>
    [Theory]
    [InlineData(HttpStatusCode.InternalServerError)]
    [InlineData(HttpStatusCode.BadGateway)]
    [InlineData(HttpStatusCode.GatewayTimeout)]
    public async Task given_a_server_error_with_error_87_when_sending_should_not_send_again(HttpStatusCode status)
    {
        var handler = new TopicHandler(Original);
        handler.SendStatuses.Enqueue(status);
        var client = Client(handler);

        await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => SendAsync(client));
        Assert.Single(handler.SendBodies);
    }

    [Fact]
    public async Task given_a_507_with_error_4109_when_sending_should_report_the_refusal()
    {
        var handler = new TopicHandler(Original)
        {
            SendRefusal = """{"id":4109,"code":"free_space_reserve_reached","reason":"reserve"}"""
        };
        handler.SendStatuses.Enqueue(HttpStatusCode.InsufficientStorage);
        var client = Client(handler);

        var refusal = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => SendAsync(client));
        Assert.Equal(VsrError.FREE_SPACE_RESERVE_REACHED, refusal.StatusCode);
    }

    /// <summary>
    ///     Only the server's 507 proves that the partition committed nothing, so the body of error 4109 under another
    ///     status names no error.
    /// </summary>
    [Theory]
    [InlineData(HttpStatusCode.Unauthorized)]
    [InlineData(HttpStatusCode.BadRequest)]
    [InlineData(HttpStatusCode.InternalServerError)]
    public async Task given_a_4109_body_under_another_status_when_sending_should_not_report_error_4109(
        HttpStatusCode status)
    {
        var handler = new TopicHandler(Original)
        {
            SendRefusal = """{"id":4109,"code":"free_space_reserve_reached","reason":"reserve"}"""
        };
        handler.SendStatuses.Enqueue(status);
        var client = Client(handler);

        if (status >= HttpStatusCode.InternalServerError)
        {
            var unknown = await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() => SendAsync(client));
            var inner = Assert.IsType<IggyInvalidStatusCodeException>(unknown.InnerException);
            Assert.Equal(-1, inner.StatusCode);
        }
        else
        {
            var refusal = await Assert.ThrowsAsync<IggyInvalidStatusCodeException>(() => SendAsync(client));
            Assert.Equal(-1, refusal.StatusCode);
        }

        Assert.Single(handler.SendBodies);
    }

    [Fact]
    public async Task given_this_client_deleted_a_topic_when_sending_again_should_read_the_topic_again()
    {
        var handler = new TopicHandler(Original);
        var client = Client(handler);

        await SendAsync(client);
        await client.DeleteTopicAsync(Identifier.Numeric(1), Identifier.Numeric(3),
            TestContext.Current.CancellationToken);
        await SendAsync(client);

        Assert.Equal(2, handler.TopicReads);
    }

    [Fact]
    public async Task given_this_client_created_a_stream_and_a_topic_when_sending_again_should_keep_the_context()
    {
        var handler = new TopicHandler(Original);
        var client = Client(handler);

        await SendAsync(client);
        await client.CreateStreamAsync("created", token: TestContext.Current.CancellationToken);
        await client.CreateTopicAsync(Identifier.Numeric(1), "created", 1,
            token: TestContext.Current.CancellationToken);
        await SendAsync(client);

        Assert.Equal(1, handler.TopicReads);
        Assert.All(handler.SendBodies, body => Assert.Contains(ContextJson(Original), body));
    }

    [Fact]
    public async Task given_a_caller_context_when_polling_should_send_it_with_the_poll()
    {
        var handler = new TopicHandler(Original);
        var client = Client(handler);

        await client.PollMessagesAsync(Identifier.Numeric(1), Identifier.Numeric(2), PartitionId, Consumer.New(1),
            PollingStrategy.Next().WithContext(Recreated), 10, false, TestContext.Current.CancellationToken);

        Assert.Contains($"&context={Uri.EscapeDataString(ContextJson(Recreated))}", handler.PollQuery);
    }

    [Fact]
    public async Task given_a_fully_zero_caller_context_when_polling_should_send_none()
    {
        var handler = new TopicHandler(Original);
        var client = Client(handler);

        await client.PollMessagesAsync(Identifier.Numeric(1), Identifier.Numeric(2), PartitionId, Consumer.New(1),
            PollingStrategy.Next().WithContext(default), 10, false, TestContext.Current.CancellationToken);

        Assert.DoesNotContain("&context=", handler.PollQuery);
    }

    /// <summary>
    ///     HTTP has no route to take an incarnation from, and a drop would remove the owner fence, so the server gets
    ///     the context and refuses it with status 87.
    /// </summary>
    [Fact]
    public async Task given_a_caller_context_of_incarnation_0_with_an_owner_when_polling_should_send_it_as_it_is()
    {
        var handler = new TopicHandler(Original);
        var client = Client(handler);
        var context = new PartitionContext(0, 9, 100);

        await client.PollMessagesAsync(Identifier.Numeric(1), Identifier.Numeric(2), PartitionId, Consumer.New(1),
            PollingStrategy.Next().WithContext(context), 10, false, TestContext.Current.CancellationToken);

        Assert.Contains($"&context={Uri.EscapeDataString(ContextJson(context))}", handler.PollQuery);
    }

    [Fact]
    public async Task given_a_strategy_per_partition_when_polling_a_partition_should_poll_with_its_strategy()
    {
        var handler = new TopicHandler(Original);
        IIggyClient client = Client(handler);
        var asked = new List<uint>();

        await client.PollMessagesAsync(Identifier.Numeric(1), Identifier.Numeric(2), PartitionId, Consumer.New(1),
            partitionId =>
            {
                asked.Add(partitionId);
                return PollingStrategy.Offset(7).WithContext(Recreated);
            }, 10, false, TestContext.Current.CancellationToken);

        Assert.Equal([PartitionId], asked);
        Assert.Contains("&value=7&", handler.PollQuery);
        Assert.Contains($"&context={Uri.EscapeDataString(ContextJson(Recreated))}", handler.PollQuery);
    }

    /// <summary>The HTTP client cannot pick a partition of a consumer group, so it cannot ask for its strategy.</summary>
    [Fact]
    public async Task given_a_strategy_per_partition_when_polling_a_group_without_a_partition_should_refuse_it()
    {
        var handler = new TopicHandler(Original);
        IIggyClient client = Client(handler);

        await Assert.ThrowsAsync<FeatureUnavailableException>(() => client.PollMessagesAsync(Identifier.Numeric(1),
            Identifier.Numeric(2), null, Consumer.Group(1), _ => PollingStrategy.Next(), 10, false,
            TestContext.Current.CancellationToken));

        Assert.Empty(handler.PollQuery);
    }

    /// <summary>A server older than the node lists omits them, which reads as empty.</summary>
    [Fact]
    public async Task given_topic_details_with_node_lists_when_reading_the_topic_should_map_them()
    {
        var handler = new TopicHandler(Original);
        var client = Client(handler);

        var topic = await client.GetTopicByIdAsync(Identifier.Numeric(1), Identifier.Numeric(2),
            TestContext.Current.CancellationToken);

        var partitions = topic!.Partitions!.ToList();
        Assert.Empty(partitions[0].Members);
        Assert.Empty(partitions[0].InSyncMembers);
        Assert.Equal(new byte[] { 0, 1, 2 }, partitions[1].Members);
        Assert.Equal(new byte[] { 0 }, partitions[1].InSyncMembers);
    }

    private static HttpMessageStream Client(TopicHandler handler)
    {
        return new HttpMessageStream(new HttpClient(handler) { BaseAddress = new Uri("http://localhost") });
    }

    private static Task SendAsync(HttpMessageStream client)
    {
        return client.SendMessagesAsync(Identifier.Numeric(1), Identifier.Numeric(2),
            Partitioning.PartitionId(PartitionId), [new Message(Guid.NewGuid(), "payload"u8.ToArray())],
            TestContext.Current.CancellationToken);
    }

    private static string ContextJson(PartitionContext context)
    {
        return $"{{\"incarnation\":{context.Incarnation},\"owner_generation\":{context.OwnerGeneration}," +
               $"\"metadata_op\":{context.MetadataOp}}}";
    }

    /// <summary>
    ///     Serves the topic details of stream 1, topic 2. Each topic read reports the next of the given contexts and
    ///     keeps reporting the last one.
    /// </summary>
    private sealed class TopicHandler(params PartitionContext[] contexts) : HttpMessageHandler
    {
        private readonly Queue<PartitionContext> _contexts = new(contexts);

        internal Queue<HttpStatusCode> SendStatuses { get; } = new();

        /// <summary>The body that answers a send together with each status from <see cref="SendStatuses" />.</summary>
        internal string SendRefusal { get; init; } = """{"id":87,"code":"history_unavailable","reason":"replaced"}""";

        /// <summary>The charset that the content type of <see cref="SendRefusal" /> names.</summary>
        internal string SendRefusalCharSet { get; init; } = "utf-8";

        internal List<string> SendBodies { get; } = [];

        /// <summary>The retry deadline that each send carries for <see cref="TransientHttpRetryHandler" />.</summary>
        internal List<long?> SendDeadlines { get; } = [];

        internal int TopicReads { get; private set; }

        internal string PollQuery { get; private set; } = string.Empty;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
            CancellationToken ct)
        {
            var path = request.RequestUri!.AbsolutePath;
            if (request.Method == HttpMethod.Get && path == "/streams/1/topics/2")
            {
                if (++TopicReads > 1)
                {
                    // Keeps the deadlines of two sends apart, unless they share one.
                    await Task.Delay(50, ct);
                }

                var context = _contexts.Count > 1 ? _contexts.Dequeue() : _contexts.Peek();
                return Json(request, HttpStatusCode.OK, TopicJson(context));
            }

            if (request.Method == HttpMethod.Post && path == "/streams/1/topics/2/messages")
            {
                SendBodies.Add(await request.Content!.ReadAsStringAsync(ct));
                SendDeadlines.Add(request.Options.TryGetValue(TransientHttpRetryHandler.Deadline, out var deadline)
                    ? deadline
                    : null);
                if (!SendStatuses.TryDequeue(out var status))
                {
                    return Json(request, HttpStatusCode.OK, """{"confirmations":[]}""");
                }

                var refusal = Json(request, status, SendRefusal);
                refusal.Content.Headers.ContentType!.CharSet = SendRefusalCharSet;
                return refusal;
            }

            if (request.Method == HttpMethod.Get && path == "/streams/1/topics/2/messages")
            {
                PollQuery = request.RequestUri.Query;
                return Json(request, HttpStatusCode.OK, """{"partition_id":1,"current_offset":0,"messages":[]}""");
            }

            if (request.Method == HttpMethod.Post && path == "/streams")
            {
                return Json(request, HttpStatusCode.Created,
                    """{"id":1,"created_at":1750000000000000,"name":"created","size":"0 B","messages_count":0,"topics_count":0}""");
            }

            if (request.Method == HttpMethod.Post && path == "/streams/1/topics")
            {
                return Json(request, HttpStatusCode.Created, TopicJson(_contexts.Peek()));
            }

            return Json(request, HttpStatusCode.NoContent, string.Empty);
        }

        private static string TopicJson(PartitionContext context)
        {
            return $$"""
                     {
                       "id": 2,
                       "created_at": 1750000000000000,
                       "name": "topic",
                       "size": "0 B",
                       "message_expiry": 0,
                       "compression_algorithm": "none",
                       "max_topic_size": 0,
                       "messages_count": 0,
                       "partitions_count": 2,
                       "partitions": [
                         {
                           "id": 0,
                           "created_at": 1750000000000000,
                           "segments_count": 1,
                           "current_offset": 0,
                           "size": "0 B",
                           "messages_count": 0,
                           "context": { "incarnation": 5, "owner_generation": 0, "metadata_op": 6 }
                         },
                         {
                           "id": 1,
                           "created_at": 1750000000000000,
                           "segments_count": 1,
                           "current_offset": 0,
                           "size": "0 B",
                           "messages_count": 0,
                           "context": {{ContextJson(context)}},
                           "members": [0, 1, 2],
                           "in_sync_members": [0]
                         }
                       ]
                     }
                     """;
        }

        private static HttpResponseMessage Json(HttpRequestMessage request, HttpStatusCode status, string json)
        {
            return new HttpResponseMessage(status)
            {
                RequestMessage = request,
                Content = new StringContent(json, Encoding.UTF8, "application/json")
            };
        }
    }
}
