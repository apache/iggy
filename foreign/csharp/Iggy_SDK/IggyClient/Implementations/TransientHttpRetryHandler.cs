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
using System.Text.Json;
using System.Web;
using Apache.Iggy.Vsr;

namespace Apache.Iggy.IggyClient.Implementations;

/// <summary>
///     Replays requests the server answered with a retryable status: 503 (no caught-up primary, full
///     pipeline, view-change cancel, shard write budget), 429 (session write cap) and 507 with error 4109 (a send
///     refused below the free-space reserve of the partition primary, which stored nothing). The server signals all
///     three as transient with a Retry-After. A 507 without that error is not the server's, and a proxy can send it
///     after the server stored the write, so it stays terminal. The binary transports absorb the equivalent frames in
///     their
///     in-client replay loop, so HTTP replays here for transport parity. A write 504 stays terminal: the
///     request may still commit, so its outcome is unknown and must surface to the caller. A poll with auto commit
///     is a GET that writes, because the server stores its offset before it answers.
/// </summary>
internal sealed class TransientHttpRetryHandler : DelegatingHandler
{
    /// <summary>
    ///     Marks a request whose caller sends it again itself. A deferred poll does: each attempt asks for what is
    ///     left of its wait, so a copy of an earlier attempt would wait past the request timeout.
    /// </summary>
    internal static readonly HttpRequestOptionsKey<bool> SingleAttempt = new(nameof(SingleAttempt));

    /// <summary>
    ///     The <see cref="Environment.TickCount64" /> past which no retry of a request starts, so the requests of one
    ///     call can share a budget. A request without it gets a budget of its own.
    /// </summary>
    internal static readonly HttpRequestOptionsKey<long> Deadline = new(nameof(Deadline));

    private const string AutoCommitQueryKey = "auto_commit";

    private static readonly TimeSpan RetryDeadline = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan RetryInterval = TimeSpan.FromMilliseconds(50);

    public TransientHttpRetryHandler(HttpMessageHandler innerHandler) : base(innerHandler)
    {
    }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
        CancellationToken cancellationToken)
    {
        if (request.Options.TryGetValue(SingleAttempt, out var single) && single)
        {
            return await base.SendAsync(request, cancellationToken);
        }

        var deadline = request.Options.TryGetValue(Deadline, out var shared) ? shared : NewDeadline();
        byte[]? bufferedContent = null;
        if (request.Content is not null)
        {
            bufferedContent = await request.Content.ReadAsByteArrayAsync(cancellationToken);
        }

        while (true)
        {
            HttpResponseMessage response = await base.SendAsync(CloneRequest(request, bufferedContent),
                cancellationToken);
            if (!await IsRetryableAsync(request, response, cancellationToken))
            {
                return response;
            }

            var delay = response.Headers.RetryAfter?.Delta ?? RetryInterval;
            if (Environment.TickCount64 + (long)delay.TotalMilliseconds >= deadline)
            {
                return response;
            }

            // An unread body would hold its connection during the delay.
            await response.Content.ReadAsByteArrayAsync(cancellationToken);
            await Task.Delay(delay, cancellationToken);

            // The delay can end late, and no attempt starts past the deadline.
            if (Environment.TickCount64 >= deadline)
            {
                return response;
            }

            response.Dispose();
        }
    }

    /// <summary>The <see cref="Deadline" /> of a call whose first request starts now.</summary>
    internal static long NewDeadline()
    {
        return Environment.TickCount64 + (long)RetryDeadline.TotalMilliseconds;
    }

    private static async Task<bool> IsRetryableAsync(HttpRequestMessage request, HttpResponseMessage response,
        CancellationToken cancellationToken)
    {
        var statusCode = response.StatusCode;
        if (statusCode is HttpStatusCode.ServiceUnavailable or HttpStatusCode.TooManyRequests)
        {
            return true;
        }

        if (statusCode == HttpStatusCode.InsufficientStorage)
        {
            return await ErrorIdAsync(response, cancellationToken) == VsrError.FREE_SPACE_RESERVE_REACHED;
        }

        // A read that timed out in the partition plane (e.g. a poll racing the reconciler that has not yet
        // materialised a fresh topic's partition group) has no side effects, so it replays. A write 504 is an
        // unknown outcome and stays terminal.
        return statusCode == HttpStatusCode.GatewayTimeout && request.Method == HttpMethod.Get
                                                           && !AutoCommits(request.RequestUri);
    }

    /// <summary>
    ///     The error id of the server's JSON body, or null for a body that is not one. The body stays buffered, so the
    ///     caller can still read it.
    /// </summary>
    private static async Task<int?> ErrorIdAsync(HttpResponseMessage response, CancellationToken cancellationToken)
    {
        var bytes = await response.Content.ReadAsByteArrayAsync(cancellationToken);
        try
        {
            using var body = JsonDocument.Parse(bytes);
            return body.RootElement.ValueKind == JsonValueKind.Object
                   && body.RootElement.TryGetProperty("id", out var id)
                   && id.ValueKind == JsonValueKind.Number
                   && id.TryGetInt32(out var value)
                ? value
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static bool AutoCommits(Uri? uri)
    {
        return uri is not null
               && bool.TryParse(HttpUtility.ParseQueryString(uri.Query)[AutoCommitQueryKey], out var autoCommit)
               && autoCommit;
    }

    /// <summary>
    ///     An <see cref="HttpRequestMessage" /> is single-use, so every attempt sends a copy built from the
    ///     buffered body.
    /// </summary>
    private static HttpRequestMessage CloneRequest(HttpRequestMessage request, byte[]? bufferedContent)
    {
        var clone = new HttpRequestMessage(request.Method, request.RequestUri)
        {
            Version = request.Version,
            VersionPolicy = request.VersionPolicy
        };

        foreach (var header in request.Headers)
        {
            clone.Headers.TryAddWithoutValidation(header.Key, header.Value);
        }

        if (bufferedContent is not null)
        {
            clone.Content = new ByteArrayContent(bufferedContent);
            foreach (var header in request.Content!.Headers)
            {
                clone.Content.Headers.TryAddWithoutValidation(header.Key, header.Value);
            }
        }

        foreach (var option in request.Options)
        {
            clone.Options.Set(new HttpRequestOptionsKey<object?>(option.Key), option.Value);
        }

        return clone;
    }
}
