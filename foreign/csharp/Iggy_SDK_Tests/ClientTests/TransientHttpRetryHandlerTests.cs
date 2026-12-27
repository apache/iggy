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
using System.Net.Http.Headers;
using System.Text;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient.Implementations;

namespace Apache.Iggy.Tests.ClientTests;

/// <summary>
///     A primary below its free-space reserve refuses a send with 507 and error 4109 and commits nothing, so the
///     handler sends it again, as it does after a 503. A proxy can answer 507 after the server stored the send, so a
///     507 without that error is not sent again.
/// </summary>
public sealed class TransientHttpRetryHandlerTests
{
    private const string SendUri = "http://localhost/streams/1/topics/2/messages";
    private const string SendBody = """{"messages":[]}""";
    private const string ProxyPage = "<html><body>507 Insufficient Storage</body></html>";

    private const string FreeSpaceReserveReached =
        """{"id":4109,"code":"free_space_reserve_reached","reason":"Free space on the data disk would fall below [node] free_space_reserve with this batch; retry after backoff on the same replica","field":null}""";

    private const string TransientNotAccepted =
        """{"id":58,"code":"transient_not_accepted","reason":"The request was not accepted","field":null}""";

    [Fact]
    public async Task given_a_send_refused_below_the_free_space_reserve_when_space_returns_should_send_it_again()
    {
        var server = new RecordingHandler(
            (HttpStatusCode.InsufficientStorage, FreeSpaceReserveReached),
            (HttpStatusCode.InsufficientStorage, FreeSpaceReserveReached),
            (HttpStatusCode.Created, null));
        using var client = new HttpMessageInvoker(new TransientHttpRetryHandler(server));

        using var response = await client.SendAsync(Send(), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        Assert.Equal([SendBody, SendBody, SendBody], server.Bodies);
    }

    [Theory]
    [InlineData(ProxyPage)]
    [InlineData("")]
    [InlineData(TransientNotAccepted)]
    [InlineData("""{"id":"4109"}""")]
    [InlineData("""{"id":null}""")]
    [InlineData("""{"id":57,"id":4109,"code":"free_space_reserve_reached"}""")]
    [InlineData("""{"id":4109,"code":"free_space_reserve_reached","code":"free_space_reserve_reached"}""")]
    [InlineData("""{"id":4109,"code":"4109"}""")]
    [InlineData("""{"id":4109,"code":"other"}""")]
    [InlineData("""{"id":4109}""")]
    public async Task given_a_send_answered_with_a_507_that_is_not_the_servers_should_not_send_it_again(string body)
    {
        var server = new RecordingHandler(
            (HttpStatusCode.InsufficientStorage, body),
            (HttpStatusCode.Created, null));
        using var client = new HttpMessageInvoker(new TransientHttpRetryHandler(server));

        using var response = await client.SendAsync(Send(), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.InsufficientStorage, response.StatusCode);
        Assert.Equal(body, await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        Assert.Equal([SendBody], server.Bodies);
    }

    [Fact]
    public async Task given_a_pause_that_outlasts_the_budget_when_refused_should_return_the_refusal_at_once()
    {
        var server = new RecordingHandler(
            (HttpStatusCode.InsufficientStorage, FreeSpaceReserveReached),
            (HttpStatusCode.Created, null))
        { RetryAfter = TimeSpan.FromSeconds(31) };
        using var client = new HttpMessageInvoker(new TransientHttpRetryHandler(server));

        using var response = await client.SendAsync(Send(), TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.InsufficientStorage, response.StatusCode);
        Assert.Equal(FreeSpaceReserveReached,
            await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));
        Assert.Equal([SendBody], server.Bodies);
    }

    [Fact]
    public async Task given_a_shared_deadline_when_the_pause_outlasts_it_should_return_the_refusal_at_once()
    {
        var server = new RecordingHandler(
            (HttpStatusCode.InsufficientStorage, FreeSpaceReserveReached),
            (HttpStatusCode.Created, null))
        { RetryAfter = TimeSpan.FromSeconds(10) };
        using var client = new HttpMessageInvoker(new TransientHttpRetryHandler(server));
        var send = Send();
        send.Options.Set(TransientHttpRetryHandler.Deadline, Environment.TickCount64 + 1000);

        using var response = await client.SendAsync(send, TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.InsufficientStorage, response.StatusCode);
        Assert.Equal([SendBody], server.Bodies);
    }

    [Fact]
    public async Task given_a_send_answered_with_a_507_whose_body_ends_early_should_report_an_unknown_outcome()
    {
        var server = new ContentHandler(
            (HttpStatusCode.InsufficientStorage, () => new FailingContent()),
            (HttpStatusCode.Created, () => null));
        using var client = new HttpClient(new TransientHttpRetryHandler(server));

        await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() =>
            client.SendAsync(Send(), TestContext.Current.CancellationToken));
        Assert.Equal(1, server.Requests);
    }

    /// <summary>
    ///     The server's refusal is a short object, so a longer body proves nothing, even one that starts as the
    ///     refusal.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task given_a_send_answered_with_a_507_whose_body_is_too_long_should_report_an_unknown_outcome(
        bool announcesLength)
    {
        var body = FreeSpaceReserveReached + new string(' ', 4096);
        var server = new ContentHandler(
            (HttpStatusCode.InsufficientStorage, () => new BodyContent(body, announcesLength)),
            (HttpStatusCode.Created, () => null));
        using var client = new HttpMessageInvoker(new TransientHttpRetryHandler(server));

        await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() =>
            client.SendAsync(Send(), TestContext.Current.CancellationToken));
        Assert.Equal(1, server.Requests);
    }

    [Fact]
    public async Task given_a_send_answered_with_a_507_whose_body_ends_late_should_report_an_unknown_outcome()
    {
        var body = new StalledContent();
        var server = new ContentHandler(
            (HttpStatusCode.InsufficientStorage, () => body),
            (HttpStatusCode.Created, () => null));
        using var client = new HttpMessageInvoker(new TransientHttpRetryHandler(server));
        var send = Send();
        send.Options.Set(TransientHttpRetryHandler.Deadline, Environment.TickCount64 + 200);

        await Assert.ThrowsAsync<VsrRequestOutcomeUnknownException>(() =>
            client.SendAsync(send, TestContext.Current.CancellationToken)
                .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));
        Assert.Equal(1, server.Requests);
        Assert.True(body.Disposed);
    }

    /// <summary>A canceled caller gets no response, so the handler disposes the one it holds.</summary>
    [Theory]
    [InlineData(HttpStatusCode.ServiceUnavailable)]
    [InlineData(HttpStatusCode.InsufficientStorage)]
    public async Task given_a_caller_that_cancels_while_a_refusal_is_held_should_dispose_the_refusal(
        HttpStatusCode status)
    {
        var body = new StalledContent();
        var server = new ContentHandler(
            (status, () => body),
            (HttpStatusCode.Created, () => null))
        { RetryAfter = TimeSpan.FromSeconds(10) };
        using var client = new HttpMessageInvoker(new TransientHttpRetryHandler(server));
        using var canceled = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        canceled.CancelAfter(TimeSpan.FromMilliseconds(100));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            client.SendAsync(Send(), canceled.Token)
                .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));
        Assert.Equal(1, server.Requests);
        Assert.True(body.Disposed);
    }

    [Theory]
    [InlineData(HttpStatusCode.ServiceUnavailable)]
    [InlineData(HttpStatusCode.TooManyRequests)]
    public async Task given_a_refusal_whose_body_stalls_should_send_it_again(HttpStatusCode status)
    {
        var server = new ContentHandler(
            (status, () => new StalledContent()),
            (HttpStatusCode.Created, () => null));
        using var client = new HttpMessageInvoker(new TransientHttpRetryHandler(server));

        using var response = await client.SendAsync(Send(), TestContext.Current.CancellationToken)
            .WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        Assert.Equal(2, server.Requests);
    }

    private static HttpRequestMessage Send()
    {
        return new HttpRequestMessage(HttpMethod.Post, SendUri)
        {
            Content = new StringContent(SendBody, Encoding.UTF8, "application/json")
        };
    }

    /// <summary>
    ///     Answers each request with the next scripted status and content, and with <see cref="RetryAfter" /> when it
    ///     is set.
    /// </summary>
    private sealed class ContentHandler(params (HttpStatusCode Status, Func<HttpContent?> Content)[] answers)
        : HttpMessageHandler
    {
        internal int Requests { get; private set; }

        internal TimeSpan? RetryAfter { get; init; }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var (status, content) = answers[Requests++];
            var response = new HttpResponseMessage(status) { RequestMessage = request };
            if (content() is { } body)
            {
                response.Content = body;
            }

            if (RetryAfter is { } delay)
            {
                response.Headers.RetryAfter = new RetryConditionHeaderValue(delay);
            }

            return Task.FromResult(response);
        }
    }

    /// <summary>A body that announces its length only when asked to.</summary>
    private sealed class BodyContent(string body, bool announcesLength) : HttpContent
    {
        private readonly byte[] _bytes = Encoding.UTF8.GetBytes(body);

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            return stream.WriteAsync(_bytes, 0, _bytes.Length);
        }

        protected override bool TryComputeLength(out long length)
        {
            length = _bytes.Length;
            return announcesLength;
        }
    }

    /// <summary>A body whose connection closes before it arrives.</summary>
    private sealed class FailingContent : HttpContent
    {
        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            throw new HttpRequestException(HttpRequestError.ResponseEnded, "the body ended early");
        }

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }
    }

    /// <summary>A body that never arrives.</summary>
    private sealed class StalledContent : HttpContent
    {
        internal bool Disposed { get; private set; }

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context)
        {
            return Task.Delay(Timeout.Infinite);
        }

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }

        protected override void Dispose(bool disposing)
        {
            Disposed = true;
            base.Dispose(disposing);
        }
    }

    /// <summary>Answers each request with the next scripted status and body, and records the body it got.</summary>
    private sealed class RecordingHandler(params (HttpStatusCode Status, string? Body)[] answers) : HttpMessageHandler
    {
        internal List<string> Bodies { get; } = [];

        internal TimeSpan RetryAfter { get; init; } = TimeSpan.Zero;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            Bodies.Add(await request.Content!.ReadAsStringAsync(ct));
            var (status, body) = answers[Bodies.Count - 1];
            var response = new HttpResponseMessage(status) { RequestMessage = request };
            if (body is not null)
            {
                response.Content = new StringContent(body, Encoding.UTF8, "application/json");
                response.Headers.RetryAfter = new RetryConditionHeaderValue(RetryAfter);
            }

            return response;
        }
    }
}
