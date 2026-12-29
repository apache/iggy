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
using Apache.Iggy.Exceptions;
using Apache.Iggy.Vsr;

namespace Apache.Iggy.IggyClient.Implementations;

/// <summary>
///     Replays requests the server answered with a retryable status: 503 (no caught-up primary, full pipeline,
///     view-change cancel, shard write budget), 429 (session write cap) and 507 with error 4109 (a send that the
///     partition primary refused for its free-space reserve, so the partition committed nothing of it). The server
///     signals all three as transient with a Retry-After. A 507 without that error is not the server's, and a proxy can
///     send it after the server stored the write, so it stays terminal. The binary transports absorb the equivalent
///     frames in their in-client replay loop, so HTTP replays here for transport parity. A write 504 stays terminal:
///     the request may still commit, so its outcome is unknown and must surface to the caller. A poll with auto commit
///     is a GET that writes, because the server stores its offset before it answers.
/// </summary>
internal sealed class TransientHttpRetryHandler : DelegatingHandler
{
    /// <summary>
    ///     Tracks whether a write request is currently on the wire (as opposed to waiting before a retry after a clear
    ///     refusal). Set before each transport dispatch and cleared before sleeping on a retryable refusal.
    /// </summary>
    internal sealed class WriteDispatchState
    {
        internal bool Dispatched;
    }

    /// <summary>
    ///     Carries a <see cref="WriteDispatchState" /> so callers can tell whether a cancellation interrupted a write
    ///     on the wire or a backoff wait after a clear refusal.
    /// </summary>
    internal static readonly HttpRequestOptionsKey<WriteDispatchState> DispatchState = new(nameof(DispatchState));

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
    private const string FreeSpaceRefusalCode = "free_space_reserve_reached";

    /// <summary>The largest body of a 507 that the handler reads. The server's refusal is a short object.</summary>
    private const int MaxRefusalBodySize = 4096;

    private static readonly TimeSpan RetryDeadline = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan RetryInterval = TimeSpan.FromMilliseconds(50);

    public TransientHttpRetryHandler(HttpMessageHandler innerHandler) : base(innerHandler)
    {
    }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request,
        CancellationToken cancellationToken)
    {
        request.Options.TryGetValue(DispatchState, out var dispatch);
        if (request.Options.TryGetValue(SingleAttempt, out var single) && single)
        {
            if (dispatch is not null)
            {
                dispatch.Dispatched = true;
            }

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
            if (dispatch is not null)
            {
                dispatch.Dispatched = true;
            }

            HttpResponseMessage response = await base.SendAsync(CloneRequest(request, bufferedContent),
                cancellationToken);
            if (!IsRetryable(request, response.StatusCode)
                || (response.StatusCode == HttpStatusCode.InsufficientStorage
                    && !await IsFreeSpaceRefusalAsync(request, response, deadline, cancellationToken)))
            {
                return response;
            }

            if (dispatch is not null)
            {
                dispatch.Dispatched = false;
            }

            var delay = response.Headers.RetryAfter?.Delta ?? RetryInterval;
            if (Environment.TickCount64 + (long)delay.TotalMilliseconds >= deadline)
            {
                return response;
            }

            // The body of a 503 or a 429 stays unread, because it can stall past the deadline. The caller reads it if
            // the delay ends past the deadline.
            try
            {
                await Task.Delay(delay, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                response.Dispose();
                throw;
            }

            // The delay can end late, and no attempt starts past the deadline.
            if (Environment.TickCount64 >= deadline)
            {
                return response;
            }

            response.Dispose();
        }
    }

    /// <summary>The <see cref="Deadline" /> of a call whose first request starts now.</summary>
    internal static long NewDeadline(TimeSpan? budget = null)
    {
        return Environment.TickCount64 + (long)(budget ?? RetryDeadline).TotalMilliseconds;
    }

    /// <summary>
    ///     Whether <paramref name="body" /> is the server's refusal below the free-space reserve: one object with one
    ///     <c>id</c> of 4109 and one <c>code</c> that names the same error. A body with two ids or a code of another
    ///     error is not the server's.
    /// </summary>
    internal static bool IsFreeSpaceRefusal(byte[] body)
    {
        try
        {
            using var document = JsonDocument.Parse(body);
            if (document.RootElement.ValueKind != JsonValueKind.Object)
            {
                return false;
            }

            var hasId = false;
            var hasCode = false;
            foreach (var property in document.RootElement.EnumerateObject())
            {
                var value = property.Value;
                if (property.NameEquals("id"))
                {
                    if (hasId || value.ValueKind != JsonValueKind.Number || !value.TryGetInt32(out var id)
                        || id != VsrError.FREE_SPACE_RESERVE_REACHED)
                    {
                        return false;
                    }

                    hasId = true;
                }
                else if (property.NameEquals("code"))
                {
                    if (hasCode || value.ValueKind != JsonValueKind.String || !value.ValueEquals(FreeSpaceRefusalCode))
                    {
                        return false;
                    }

                    hasCode = true;
                }
            }

            return hasId && hasCode;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static bool IsRetryable(HttpRequestMessage request, HttpStatusCode statusCode)
    {
        if (statusCode is HttpStatusCode.ServiceUnavailable or HttpStatusCode.TooManyRequests
            or HttpStatusCode.InsufficientStorage)
        {
            return true;
        }

        // A read that timed out in the partition plane (e.g. a poll racing the reconciler that has not yet
        // materialised a fresh topic's partition group) has no side effects, so it replays. A write 504 is an
        // unknown outcome and stays terminal.
        return statusCode == HttpStatusCode.GatewayTimeout && !MayCommit(request);
    }

    /// <summary>
    ///     Reads the body of a 507 up to <see cref="MaxRefusalBodySize" /> bytes and until <paramref name="deadline" />.
    ///     The body stays buffered, so the caller can still read it. A write whose body ends early, grows past the size
    ///     or is still arriving at the deadline may have landed, so it ends with an unknown outcome.
    /// </summary>
    /// <exception cref="VsrRequestOutcomeUnknownException">The write may have landed.</exception>
    private static async Task<bool> IsFreeSpaceRefusalAsync(HttpRequestMessage request, HttpResponseMessage response,
        long deadline, CancellationToken cancellationToken)
    {
        try
        {
            // The load keeps running past the deadline until the dispose below ends its read.
            var remaining = TimeSpan.FromMilliseconds(Math.Max(0, deadline - Environment.TickCount64));
            await response.Content.LoadIntoBufferAsync(MaxRefusalBodySize).WaitAsync(remaining, cancellationToken);
            return IsFreeSpaceRefusal(await response.Content.ReadAsByteArrayAsync(cancellationToken));
        }
        catch (Exception error) when (MayCommit(request)
                                      && error is HttpRequestException or IOException or TimeoutException)
        {
            response.Dispose();
            throw new VsrRequestOutcomeUnknownException(error);
        }
        catch
        {
            response.Dispose();
            throw;
        }
    }

    /// <summary>Whether the request can write. A poll with auto commit is a GET that stores its offset.</summary>
    private static bool MayCommit(HttpRequestMessage request)
    {
        return request.Method != HttpMethod.Get || AutoCommits(request.RequestUri);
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
