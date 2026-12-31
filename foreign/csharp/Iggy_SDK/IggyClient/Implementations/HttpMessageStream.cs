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
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO.Hashing;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Auth;
using Apache.Iggy.Contracts.Http;
using Apache.Iggy.Contracts.Http.Auth;
using Apache.Iggy.Contracts.Tcp;
using Apache.Iggy.Encryption;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Headers;
using Apache.Iggy.JsonConverters;
using Apache.Iggy.Kinds;
using Apache.Iggy.Mappers;
using Apache.Iggy.Messages;
using Apache.Iggy.StringHandlers;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Partitioning = Apache.Iggy.Kinds.Partitioning;

namespace Apache.Iggy.IggyClient.Implementations;

/// <summary>
///     Implementation of <see cref="IIggyClient" /> that uses <see cref="HttpClient" /> to communicate with the server.
/// </summary>
public partial class HttpMessageStream : IIggyClient
{
    private const string Context = "csharp-sdk";
    private const int DeferredRetryIntervalMs = 50;
    private const int DeferredRetryMaxIntervalMs = 1_000;

    /// <summary>A plain poll that stores its offset: no wait and no byte limit, as the plain poll has none.</summary>
    private static readonly DeferredPollOptions CommittingPlainPoll = new()
    {
        MaxWait = TimeSpan.Zero,
        MaxBytes = uint.MaxValue
    };

    private readonly bool _allowAutoCommitWithEncryptor;
    private readonly SemaphoreSlim _deferredRequests =
        new(DeferredPollOptions.MAX_PARKED_REQUESTS, DeferredPollOptions.MAX_PARKED_REQUESTS);
    private readonly ConsumerGroupClientState _groupState = new();
    private readonly HttpClient _httpClient;
    private readonly object _progressGate = new();

    /// <summary>
    ///     The partitions blocked by a committing poll whose outcome is unknown, by the local operation that
    ///     <see cref="AbandonOperationAsync" /> takes.
    /// </summary>
    private readonly Dictionary<ulong, ProgressKey> _progressBlocks = [];

    /// <summary>The progress polls of each spelled partition run one at a time, so a block check and its arm are one step.</summary>
    private readonly Dictionary<ProgressKey, (SemaphoreSlim Lane, int Holders)> _progressLanes = [];

    private long _progressOperations;

    //TODO - create mechanism for refreshing jwt token
    //TODO - replace the HttpClient with IHttpClientFactory, when implementing support for ASP.NET Core DI
    //TODO - the error handling pattern is pretty ugly, look into moving it into an extension method
    private readonly JsonSerializerOptions _jsonSerializerOptions;

    internal HttpMessageStream(HttpClient httpClient, IMessageEncryptor? encryptor = null,
        bool allowAutoCommitWithEncryptor = false)
    {
        _httpClient = httpClient;
        MessageEncryptor = encryptor;
        _allowAutoCommitWithEncryptor = allowAutoCommitWithEncryptor;

        _jsonSerializerOptions = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
            Converters = { new JsonStringEnumConverter(JsonNamingPolicy.SnakeCaseLower) }
        };
    }

    /// <inheritdoc />
    public ConnectionState State => ConnectionState.Authenticated;

    /// <inheritdoc />
    public async Task<StreamResponse?> CreateStreamAsync(string name, StreamOptions? options = null,
        CancellationToken token = default)
    {
        var json = JsonSerializer.Serialize(new CreateStreamRequest(name, CreateOptions(options?.ToDictionary())),
            _jsonSerializerOptions);

        var data = new StringContent(json, Encoding.UTF8, "application/json");

        var response = await _httpClient.PostAsync("/streams", data, token);

        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<StreamResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);

        return null;
    }

    /// <inheritdoc />
    public async Task DeleteStreamAsync(Identifier streamId, CancellationToken token = default)
    {
        var response = await _httpClient.DeleteAsync($"/streams/{streamId}", token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }

        _groupState.InvalidateTopicDiscovery();
    }

    /// <inheritdoc />
    public async Task<StreamResponse?> GetStreamByIdAsync(Identifier streamId, CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync($"/streams/{streamId}", token);

        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<StreamResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);

        return null;
    }

    /// <inheritdoc />
    public async Task UpdateStreamAsync(Identifier streamId, StreamUpdate update, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(update);
        await PutUpdateAsync($"/streams/{streamId}", update.ToPatch(), token);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<StreamResponse>> GetStreamsAsync(CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync("/streams", token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<IReadOnlyList<StreamResponse>>(_jsonSerializerOptions,
                       token)
                   ?? Array.Empty<StreamResponse>();
        }

        await HandleResponseAsync(response);
        return Array.Empty<StreamResponse>();
    }

    /// <inheritdoc />
    public Task<Page<StreamResponse>> GetStreamsPageAsync(NamedPageQuery query, CancellationToken token = default)
    {
        return GetPageAsync<StreamResponse>("/streams", query, token);
    }

    /// <inheritdoc />
    public async Task<TopicResponse?> CreateTopicAsync(Identifier streamId, string name, uint partitionsCount,
        TopicOptions? options = null, CancellationToken token = default)
    {
        var json = JsonSerializer.Serialize(new CreateTopicRequest(name, partitionsCount,
            CreateOptions((options ?? new TopicOptions()).ToDictionary())), _jsonSerializerOptions);
        var data = new StringContent(json, Encoding.UTF8, "application/json");

        var response = await _httpClient.PostAsync($"/streams/{streamId}/topics", data, token);

        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<TopicResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);

        return null;
    }

    /// <inheritdoc />
    public async Task UpdateTopicAsync(Identifier streamId, Identifier topicId, TopicUpdate update,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(update);
        await PutUpdateAsync($"/streams/{streamId}/topics/{topicId}", update.ToPatch(), token);
    }

    /// <inheritdoc />
    public async Task DeleteTopicAsync(Identifier streamId, Identifier topicId, CancellationToken token = default)
    {
        var response = await _httpClient.DeleteAsync($"/streams/{streamId}/topics/{topicId}", token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }

        _groupState.InvalidateTopicDiscovery();
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<TopicResponse>> GetTopicsAsync(Identifier streamId,
        CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync($"/streams/{streamId}/topics", token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<IReadOnlyList<TopicResponse>>(_jsonSerializerOptions, token)
                   ?? Array.Empty<TopicResponse>();
        }

        await HandleResponseAsync(response);
        return Array.Empty<TopicResponse>();
    }

    /// <inheritdoc />
    public Task<Page<TopicResponse>> GetTopicsPageAsync(Identifier streamId, NamedPageQuery query,
        CancellationToken token = default)
    {
        return GetPageAsync<TopicResponse>($"/streams/{streamId}/topics", query, token);
    }

    /// <inheritdoc />
    public async Task<TopicResponse?> GetTopicByIdAsync(Identifier streamId, Identifier topicId,
        CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync($"/streams/{streamId}/topics/{topicId}", token);

        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<TopicResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);

        return null;
    }

    /// <summary>Per-call timeout enforced on HTTP sends, independent of the longer HttpClient timeout used for deferred polls.</summary>
    internal TimeSpan WriteTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <inheritdoc />
    public async Task<SendMessagesResponse> SendMessagesAsync(Identifier streamId, Identifier topicId,
        Partitioning partitioning, IList<Message> messages,
        CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(token);
        budget.CancelAfter(WriteTimeout);
        var deadline = TransientHttpRetryHandler.NewDeadline(WriteTimeout);
        if (MessageEncryptor is not null)
        {
            var encrypted = new List<Message>(messages.Count);
            foreach (var message in messages)
            {
                encrypted.Add(EncryptCopy(message, MessageEncryptor));
            }

            messages = encrypted;
        }

        var key = new TopicKey(streamId, topicId);
        // The server refuses a replaced incarnation with a 400 and error 87 before admission, so the send goes out
        // once more under a fresh context, within the retry budget of the first attempt.
        IggyInvalidStatusCodeException? refusal = null;
        while (true)
        {
            Partitioning resolved;
            PartitionContext? context;
            try
            {
                resolved = partitioning.Kind != Enums.Partitioning.PartitionId
                    ? await ResolvePartitioningAsync(streamId, topicId, partitioning, budget.Token)
                    : partitioning;
                var partitionId = BinaryPrimitives.ReadUInt32LittleEndian(resolved.Bytes);
                context = _groupState.SendContext(key, partitionId)
                          ?? await DiscoverSendContextAsync(streamId, topicId, partitionId, budget.Token);
            }
            catch (OperationCanceledException) when (!token.IsCancellationRequested)
            {
                if (refusal is not null)
                {
                    throw refusal;
                }

                throw VsrError.Exception(VsrError.TRANSIENT_NOT_ACCEPTED, "The send deadline expired.");
            }

            var request = new MessageSendRequest
            {
                StreamId = streamId,
                TopicId = topicId,
                Partitioning = resolved,
                Messages = messages,
                Context = context
            };
            var json = JsonSerializer.Serialize(request, _jsonSerializerOptions);
            using var post = new HttpRequestMessage(HttpMethod.Post,
                $"/streams/{request.StreamId}/topics/{request.TopicId}/messages");
            post.Content = new StringContent(json, Encoding.UTF8, "application/json");
            post.Options.Set(TransientHttpRetryHandler.Deadline, deadline);
            token.ThrowIfCancellationRequested();
            if (budget.IsCancellationRequested || Environment.TickCount64 >= deadline)
            {
                throw refusal ?? VsrError.Exception(VsrError.TRANSIENT_NOT_ACCEPTED, "The send deadline expired.");
            }

            HttpResponseMessage response;
            try
            {
                response = await SendWriteAsync(post, budget.Token);
            }
            catch (OperationCanceledException) when (!token.IsCancellationRequested)
            {
                throw refusal ?? VsrError.Exception(VsrError.TRANSIENT_NOT_ACCEPTED, "The send deadline expired.");
            }

            using var reply = response;
            try
            {
                await CheckWriteResponseAsync(reply);
            }
            catch (IggyInvalidStatusCodeException error) when (
                (reply.StatusCode == HttpStatusCode.BadRequest && error.StatusCode == VsrError.HISTORY_UNAVAILABLE)
                || (reply.StatusCode == HttpStatusCode.NotFound && error.StatusCode == VsrError.PARTITION_NOT_FOUND))
            {
                _groupState.InvalidateTopic(key);
                if (refusal is not null)
                {
                    throw;
                }

                refusal = error;
                continue;
            }

            try
            {
                var sent = await reply.Content.ReadFromJsonAsync<SendMessagesResponse>(_jsonSerializerOptions,
                    budget.Token);
                if (sent?.Confirmations is null || sent.Confirmations.Any(item => item is null))
                {
                    throw new InvalidResponseException("Send messages reply carried no usable confirmation list.");
                }

                return sent;
            }
            catch (Exception error) when (error is JsonException or HttpRequestException or IOException
                or OperationCanceledException or InvalidResponseException or InvalidOperationException)
            {
                throw new VsrRequestOutcomeUnknownException(error);
            }
        }
    }

    /// <inheritdoc />
    public async Task<PolledMessages> PollMessagesAsync(Identifier streamId, Identifier topicId, uint partitionId,
        Consumer consumer, PollingStrategy strategy, PollOptions options, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.ValidatePoll(partitionId, strategy);
        return await PollAsync(streamId, topicId, partitionId, consumer, strategy, options.Count,
            options.Commit.Mode == CommitMode.OnRead, options.Wire, token);
    }

    /// <inheritdoc />
    public async Task<PolledMessagesRental> PollMessagesRentedAsync(Identifier streamId, Identifier topicId,
        uint partitionId, Consumer consumer, PollingStrategy strategy, PollOptions options,
        CancellationToken token = default)
    {
        var messages = await PollMessagesAsync(streamId, topicId, partitionId, consumer, strategy, options, token);
        return BinaryMapper.ToRentedMessages(messages);
    }

    /// <inheritdoc />
    public Task<PolledMessages> PollMessagesAsync(Identifier streamId, Identifier topicId, uint? partitionId,
        Consumer consumer,
        PollingStrategy pollingStrategy, uint count, bool autoCommit, CancellationToken token = default)
    {
        // The server refuses a GET that stores an offset, so a committing poll is a deferred POST without a wait.
        return PollAsync(streamId, topicId, partitionId, consumer, pollingStrategy, count, autoCommit,
            autoCommit ? CommittingPlainPoll : null, token);
    }

    internal Task<PolledMessages> PollMessagesAsync(Identifier streamId, Identifier topicId, uint? partitionId,
        Consumer consumer, PollingStrategy pollingStrategy, uint count, bool autoCommit, DeferredPollOptions options,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate(count);
        return PollAsync(streamId, topicId, partitionId, consumer, pollingStrategy, count, autoCommit, options, token);
    }

    internal async Task<PolledMessagesRental> PollMessagesRentedAsync(Identifier streamId, Identifier topicId,
        uint? partitionId, Consumer consumer, PollingStrategy pollingStrategy, uint count, bool autoCommit,
        DeferredPollOptions options, CancellationToken token = default)
    {
        var messages = await PollMessagesAsync(streamId, topicId, partitionId, consumer, pollingStrategy, count,
            autoCommit, options, token);
        return BinaryMapper.ToRentedMessages(messages);
    }

    private async Task<PolledMessages> PollAsync(Identifier streamId, Identifier topicId, uint? partitionId,
        Consumer consumer, PollingStrategy pollingStrategy, uint count, bool autoCommit,
        DeferredPollOptions? deferred, CancellationToken token)
    {
        if (autoCommit && MessageEncryptor is not null && !_allowAutoCommitWithEncryptor)
        {
            // Server-side autoCommit commits the batch offset before the client decrypts, so a decryption failure
            // would permanently skip the whole batch. IggyConsumer guards this too, but the raw poll is public and
            // bypasses that path. Opt out via IggyClientConfigurator.AllowAutoCommitWithEncryptor.
            throw new InvalidOperationException(
                "AutoCommit with a message encryptor risks silent message loss: the offset is committed before decryption. Poll with autoCommit false, or set AllowAutoCommitWithEncryptor.");
        }

        if (partitionId is { } partition)
        {
            pollingStrategy.ValidatePartition(partition);
        }

        var partitionIdParam = partitionId.HasValue ? $"&partition_id={partitionId.Value}" : string.Empty;
        // A fully zero context counts as none. HTTP has no route to fill another context of incarnation 0 from, so it
        // goes as it is and the server refuses it with status 87. A drop would remove the owner fence of the caller.
        var contextParam = pollingStrategy.Context is { } context && context != default
            ? $"&context={Uri.EscapeDataString(JsonSerializer.Serialize(context, _jsonSerializerOptions))}"
            : string.Empty;
        var deferredPath = deferred is null ? string.Empty : "/deferred";
        var url = CreateUrl($"/streams/{streamId}/topics/{topicId}/messages{deferredPath}?consumer_id={consumer.ConsumerId}" +
                            $"{partitionIdParam}&kind={pollingStrategy.Kind}&value={pollingStrategy.Value}&count={count}&auto_commit={(autoCommit ? "true" : "false")}{contextParam}");

        var progress = autoCommit || pollingStrategy.Kind == MessagePolling.Next;
        var key = new ProgressKey(streamId.ToString(), topicId.ToString(), partitionId ?? 0,
            pollingStrategy.Context?.Incarnation);
        HttpResponseMessage response;
        if (deferred is null)
        {
            response = await _httpClient.GetAsync(url, token);
        }
        else if (progress)
        {
            var lane = await EnterProgressLaneAsync(key, token);
            try
            {
                response = await SendDeferredPollAsync(url, deferred, key, autoCommit, token);
            }
            finally
            {
                LeaveProgressLane(key, lane);
            }
        }
        else
        {
            response = await SendDeferredPollAsync(url, deferred, null, false, token);
        }
        if (response.IsSuccessStatusCode)
        {
            // SendAsync buffered a deferred reply, so its decode does not wait on the server. If the poll moved an
            // offset, a cancel here hides the batch that it moved past.
            var pollMessages = await response.Content.ReadFromJsonAsync<PolledMessages>(_jsonSerializerOptions,
                                   deferred is null ? token : CancellationToken.None)
                               ?? PolledMessages.Empty;

            if (MessageEncryptor is not null)
            {
                DecryptMessages(pollMessages.Messages, pollMessages.PartitionId);
            }

            pollMessages.RequestStart = pollingStrategy;
            return pollMessages;
        }

        await HandleResponseAsync(response, true);
        return PolledMessages.Empty;
    }

    /// <inheritdoc />
    public async Task<PolledMessagesRental> PollMessagesRentedAsync(Identifier streamId, Identifier topicId,
        uint? partitionId,
        Consumer consumer,
        PollingStrategy pollingStrategy, uint count, bool autoCommit, CancellationToken token = default)
    {
        var messages = await PollMessagesAsync(streamId, topicId, partitionId, consumer, pollingStrategy, count,
            autoCommit, token);
        return BinaryMapper.ToRentedMessages(messages);
    }

    /// <summary>
    ///     Sends a deferred poll until the server admits it or its request timeout passes. Every attempt asks for
    ///     what is left of the wait and the request timeout, so the server always answers before the client gives
    ///     up. Only a refusal that admitted nothing (58 or 90) is sent again.
    /// </summary>
    /// <remarks>
    ///     A poll that stores its offset is a POST, which no client or proxy sends again. The server refuses a GET
    ///     that asks for it.
    /// </remarks>
    /// <exception cref="VsrFetchProgressUncertainException">
    ///     A committing poll whose outcome is unknown: the caller canceled or the request timeout passed while it was
    ///     on the wire, the transport failed after the connect, or the server answered with an error that does not
    ///     prove that it stored nothing. Its partition stays blocked until <see cref="AbandonOperationAsync" />.
    /// </exception>
    /// <exception cref="VsrPartitionLaneBlockedException">A committing poll of the partition has an unknown outcome.</exception>
    /// <exception cref="VsrRequestOutcomeUnknownException">
    ///     The caller canceled, or the request timeout passed, while a <see cref="MessagePolling.Next" /> poll was on
    ///     the wire.
    /// </exception>
    private async Task<HttpResponseMessage> SendDeferredPollAsync(string url, DeferredPollOptions options,
        ProgressKey? progress, bool commits, CancellationToken token)
    {
        // Before the lease wait, so a client full of waiting polls cannot hide the block behind status 58.
        if (progress is { } partition)
        {
            ThrowIfProgressBlocked(partition);
        }

        var started = Stopwatch.GetTimestamp();
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(token);
        budget.CancelAfter(options.RequestTimeout);
        var sending = false;
        try
        {
            await _deferredRequests.WaitAsync(budget.Token);
            try
            {
                for (var retryDelayMs = DeferredRetryIntervalMs; ;
                     retryDelayMs = Math.Min(retryDelayMs * 2, DeferredRetryMaxIntervalMs))
                {
                    // Another spelling of the partition can block it during the lease wait or a retry pause.
                    if (progress is { } blocked)
                    {
                        ThrowIfProgressBlocked(blocked);
                    }

                    var remaining = options.Remaining(Stopwatch.GetElapsedTime(started));
                    using var request = new HttpRequestMessage(commits ? HttpMethod.Post : HttpMethod.Get, CreateUrl(
                        $"{url}&wait_us={remaining.MaxWaitUs}&min_count={remaining.MinCount}&max_bytes={remaining.MaxBytes}&request_timeout_us={remaining.RequestTimeoutUs}"));
                    request.Options.Set(TransientHttpRetryHandler.SingleAttempt, true);
                    sending = true;
                    HttpResponseMessage response;
                    try
                    {
                        response = await _httpClient.SendAsync(request, budget.Token);
                    }
                    catch (HttpRequestException error) when (commits && !IsPreSendHttpError(error))
                    {
                        throw Lose(progress!.Value, error);
                    }

                    sending = false;
                    try
                    {
                        await HandleResponseAsync(response, true);
                        return response;
                    }
                    catch (IggyInvalidStatusCodeException error) when ((!commits || ProvesNothingStored(response, error))
                        && error.StatusCode is VsrError.TRANSIENT_NOT_ACCEPTED or VsrError.DEFERRED_POLL_CAPACITY_EXCEEDED
                        && Stopwatch.GetElapsedTime(started).TotalMilliseconds + retryDelayMs
                        < options.RequestTimeout.TotalMilliseconds)
                    {
                        response.Dispose();
                    }
                    catch (IggyInvalidStatusCodeException error) when (commits && !ProvesNothingStored(response, error))
                    {
                        // The server stores the offset before it answers, so the poll may have moved past a batch it
                        // never sent.
                        response.Dispose();
                        throw Lose(progress!.Value, error);
                    }
                    catch (VsrRequestOutcomeUnknownException error) when (commits)
                    {
                        response.Dispose();
                        throw Lose(progress!.Value, error.InnerException ?? error);
                    }

                    await Task.Delay(retryDelayMs, budget.Token);
                }
            }
            finally
            {
                _deferredRequests.Release();
            }
        }
        catch (OperationCanceledException error) when (sending && commits)
        {
            // The server can store the offset before it sees that the client gave up.
            throw Lose(progress!.Value, error);
        }
        catch (OperationCanceledException error) when (sending && progress is not null)
        {
            // The server can move the offset before it sees that the client gave up.
            throw new VsrRequestOutcomeUnknownException(error);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            throw VsrError.Exception(VsrError.TRANSIENT_NOT_ACCEPTED, "The deferred poll spent its request timeout.");
        }
    }

    /// <summary>
    ///     A 503 refuses a poll before the server takes it, and the server sends a 404 only before the read. Another
    ///     4xx proves that nothing was stored only with an error that the binary protocol takes as proof.
    /// </summary>
    private static bool ProvesNothingStored(HttpResponseMessage response, IggyInvalidStatusCodeException error)
    {
        return response.StatusCode is HttpStatusCode.ServiceUnavailable or HttpStatusCode.NotFound
               || (int)response.StatusCode is >= 400 and < 500
               && CommitErrorScope.Request.ProvesNothingStored(error.StatusCode);
    }

    /// <summary>Blocks the partition of a committing poll whose outcome is unknown until the caller abandons it.</summary>
    private VsrFetchProgressUncertainException Lose(ProgressKey partition, Exception cause)
    {
        var operation = (ulong)Interlocked.Increment(ref _progressOperations);
        lock (_progressGate)
        {
            _progressBlocks[operation] = partition;
        }

        return new VsrFetchProgressUncertainException(operation, cause);
    }

    private void ThrowIfProgressBlocked(ProgressKey call)
    {
        lock (_progressGate)
        {
            foreach (var (operation, blocked) in _progressBlocks)
            {
                // Incarnation 0 names no partition, so only the names can match it.
                if (blocked.Partition == call.Partition
                    && (blocked.Stream == call.Stream && blocked.Topic == call.Topic
                        || blocked.Incarnation is not (null or 0) && blocked.Incarnation == call.Incarnation))
                {
                    throw new VsrPartitionLaneBlockedException(operation, call.Partition);
                }
            }
        }
    }

    private async Task<SemaphoreSlim> EnterProgressLaneAsync(ProgressKey partition, CancellationToken token)
    {
        var spelled = partition with { Incarnation = null };
        SemaphoreSlim lane;
        lock (_progressGate)
        {
            var (held, holders) = _progressLanes.TryGetValue(spelled, out var entry) ? entry : (new SemaphoreSlim(1, 1), 0);
            lane = held;
            _progressLanes[spelled] = (lane, holders + 1);
        }

        try
        {
            await lane.WaitAsync(token);
            return lane;
        }
        catch
        {
            LeaveProgressLane(spelled, lane, false);
            throw;
        }
    }

    private void LeaveProgressLane(ProgressKey partition, SemaphoreSlim lane, bool entered = true)
    {
        if (entered)
        {
            lane.Release();
        }

        var spelled = partition with { Incarnation = null };
        lock (_progressGate)
        {
            var (_, holders) = _progressLanes[spelled];
            if (holders == 1)
            {
                _progressLanes.Remove(spelled);
            }
            else
            {
                _progressLanes[spelled] = (lane, holders - 1);
            }
        }
    }

    /// <inheritdoc />
    /// <remarks>
    ///     Over HTTP the client keeps only committing polls with an unknown outcome. The abandon unblocks the partition
    ///     of one, and the server may still store its offset.
    /// </remarks>
    public Task AbandonOperationAsync(ulong operationId)
    {
        lock (_progressGate)
        {
            if (!_progressBlocks.Remove(operationId))
            {
                return Task.FromException(new VsrOperationNotRetainedException(operationId));
            }
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task StoreOffsetAsync(Consumer consumer, Identifier streamId, Identifier topicId, ulong offset,
        uint? partitionId, CancellationToken token = default)
    {
        return PutOffsetAsync(streamId, topicId, new StoreOffsetRequest(consumer, partitionId, offset), token);
    }

    /// <inheritdoc />
    public Task StoreOffsetAsync(Consumer consumer, Identifier streamId, Identifier topicId, ulong offset,
        uint partitionId, PartitionContext context, CancellationToken token = default)
    {
        // A fully zero context counts as none. Any other context goes as it is, as in a poll.
        return PutOffsetAsync(streamId, topicId,
            new StoreOffsetRequest(consumer, partitionId, offset) { Context = context == default ? null : context },
            token);
    }

    /// <inheritdoc />
    public Task StoreConsumerPositionAsync(Consumer consumer, Identifier streamId, Identifier topicId,
        Checkpoint checkpoint, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);
        return StoreOffsetAsync(consumer, streamId, topicId, checkpoint.Offset, checkpoint.PartitionId,
            checkpoint.Context, token);
    }

    private async Task PutOffsetAsync(Identifier streamId, Identifier topicId, StoreOffsetRequest request,
        CancellationToken token)
    {
        ThrowIfProgressBlocked(new ProgressKey(streamId.ToString(), topicId.ToString(), request.PartitionId ?? 0,
            request.Context?.Incarnation));
        var json = JsonSerializer.Serialize(request, _jsonSerializerOptions);
        using var message = new HttpRequestMessage(HttpMethod.Put,
            $"/streams/{streamId}/topics/{topicId}/consumer-offsets");
        message.Content = new StringContent(json, Encoding.UTF8, "application/json");

        await WriteOffsetAsync(message, token);
    }

    /// <summary>
    ///     Sends a batch or an offset write. The server may have applied it before a server error other than 503,
    ///     a timeout, a cancel while on the wire, or a connection lost after the send, so these end with an unknown
    ///     outcome, as on TCP.
    /// </summary>
    /// <exception cref="VsrRequestOutcomeUnknownException">The write may have landed.</exception>
    private async Task<HttpResponseMessage> SendWriteAsync(HttpRequestMessage request, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var dispatch = new TransientHttpRetryHandler.WriteDispatchState { Dispatched = true };
        request.Options.Set(TransientHttpRetryHandler.DispatchState, dispatch);
        try
        {
            return await _httpClient.SendAsync(request, token);
        }
        catch (Exception error) when (error is IOException
            || error is HttpRequestException httpError && !IsPreSendHttpError(httpError)
            || error is OperationCanceledException && dispatch.Dispatched)
        {
            throw new VsrRequestOutcomeUnknownException(error);
        }
    }

    private static bool IsPreSendHttpError(HttpRequestException error) =>
        error.HttpRequestError is HttpRequestError.ConnectionError
            or HttpRequestError.NameResolutionError
            or HttpRequestError.SecureConnectionError
            or HttpRequestError.ProxyTunnelError;

    private async Task CheckWriteResponseAsync(HttpResponseMessage response)
    {
        try
        {
            await HandleResponseAsync(response);
        }
        catch (Exception error) when (response.StatusCode >= HttpStatusCode.InternalServerError
            && response.StatusCode != HttpStatusCode.ServiceUnavailable
            && !(response.StatusCode == HttpStatusCode.InsufficientStorage
                 && error is IggyInvalidStatusCodeException { StatusCode: VsrError.FREE_SPACE_RESERVE_REACHED })
            && error is IggyInvalidStatusCodeException or HttpRequestException or IOException)
        {
            throw new VsrRequestOutcomeUnknownException(error);
        }
    }

    private async Task WriteOffsetAsync(HttpRequestMessage request, CancellationToken token)
    {
        using var response = await SendWriteAsync(request, token);
        await CheckWriteResponseAsync(response);
    }

    /// <inheritdoc />
    public async Task<OffsetResponse?> GetOffsetAsync(Consumer consumer, Identifier streamId, Identifier topicId,
        uint? partitionId, CancellationToken token = default)
    {
        var partitionIdParam = partitionId.HasValue ? $"&partition_id={partitionId.Value}" : string.Empty;
        var response = await _httpClient.GetAsync($"/streams/{streamId}/topics/{topicId}/" +
                                                  $"consumer-offsets?consumer_id={consumer.ConsumerId}{partitionIdParam}",
            token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<OffsetResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);
        return null;
    }

    /// <inheritdoc />
    public async Task DeleteOffsetAsync(Consumer consumer, Identifier streamId, Identifier topicId, uint? partitionId,
        CancellationToken token = default)
    {
        ThrowIfProgressBlocked(new ProgressKey(streamId.ToString(), topicId.ToString(), partitionId ?? 0, null));
        var partitionIdParam = partitionId.HasValue ? $"?partition_id={partitionId.Value}" : string.Empty;
        using var request = new HttpRequestMessage(HttpMethod.Delete,
            $"/streams/{streamId}/topics/{topicId}/consumer-offsets/{consumer}{partitionIdParam}");
        await WriteOffsetAsync(request, token);
    }

    /// <inheritdoc />
    /// <remarks>HTTP sends no context with a delete, so the server deletes the offset of the history that it holds.</remarks>
    public Task DeleteConsumerPositionAsync(Consumer consumer, Identifier streamId, Identifier topicId,
        Checkpoint checkpoint, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);
        return DeleteOffsetAsync(consumer, streamId, topicId, checkpoint.PartitionId, token);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<ConsumerGroupResponse>> GetConsumerGroupsAsync(Identifier streamId,
        Identifier topicId, CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync($"/streams/{streamId}/topics/{topicId}/consumer-groups", token);

        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<IReadOnlyList<ConsumerGroupResponse>>(
                       _jsonSerializerOptions, token)
                   ?? Array.Empty<ConsumerGroupResponse>();
        }

        await HandleResponseAsync(response);
        return Array.Empty<ConsumerGroupResponse>();
    }

    /// <inheritdoc />
    public Task<Page<ConsumerGroupResponse>> GetConsumerGroupsPageAsync(Identifier streamId, Identifier topicId,
        NamedPageQuery query, CancellationToken token = default)
    {
        return GetPageAsync<ConsumerGroupResponse>($"/streams/{streamId}/topics/{topicId}/consumer-groups", query,
            token);
    }

    /// <inheritdoc />
    public async Task<ConsumerGroupResponse?> GetConsumerGroupByIdAsync(Identifier streamId, Identifier topicId,
        Identifier groupId, CancellationToken token = default)
    {
        var response
            = await _httpClient.GetAsync($"/streams/{streamId}/topics/{topicId}/consumer-groups/{groupId}", token);

        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<ConsumerGroupResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);
        return null;
    }

    /// <inheritdoc />
    public async Task<ConsumerGroupResponse?> CreateConsumerGroupAsync(Identifier streamId, Identifier topicId,
        string name, CancellationToken token = default)
    {
        var json = JsonSerializer.Serialize(new CreateConsumerGroupRequest(name), _jsonSerializerOptions);

        var data = new StringContent(json, Encoding.UTF8, "application/json");

        var response
            = await _httpClient.PostAsync($"/streams/{streamId}/topics/{topicId}/consumer-groups", data, token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<ConsumerGroupResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);
        return null;
    }

    /// <inheritdoc />
    public async Task DeleteConsumerGroupAsync(Identifier streamId, Identifier topicId, Identifier groupId,
        CancellationToken token = default)
    {
        var response
            = await _httpClient.DeleteAsync($"/streams/{streamId}/topics/{topicId}/consumer-groups/{groupId}", token);
        await HandleResponseAsync(response);
    }

    /// <summary>
    ///     This method is only supported in TCP protocol
    /// </summary>
    /// <param name="token"></param>
    /// <returns></returns>
    /// <exception cref="FeatureUnavailableException"></exception>
    public Task<ClientResponse?> GetMeAsync(CancellationToken token = default)
    {
        throw new FeatureUnavailableException();
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<OptionSpec>> DescribeOptionsAsync(OptionsScope scope,
        CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync($"/options/{scope.ToString().ToLowerInvariant()}", token);
        if (response.IsSuccessStatusCode)
        {
            var specs = await response.Content.ReadFromJsonAsync<List<HttpOptionSpec>>(_jsonSerializerOptions, token);
            return specs?.Select(spec => spec.ToOptionSpec()).ToList() ?? [];
        }

        await HandleResponseAsync(response);

        return [];
    }

    /// <summary>
    ///     The REST shape of a catalog entry: the kind arrives as its name and the default as a JSON
    ///     array of byte values, where the binary transport sends a kind code and raw bytes. Mapping
    ///     it here keeps <see cref="OptionSpec" /> the one shape a caller sees on either transport.
    ///
    ///     <see cref="DefaultValue" /> is a list rather than a <c>byte[]</c> because the serializer
    ///     only reads an array into <c>byte[]</c> from a Base64 string, and the server renders the
    ///     catalog straight from its own byte vector.
    /// </summary>
    private sealed record HttpOptionSpec(string Key, string Kind, IReadOnlyList<byte>? DefaultValue,
        string? Description, bool Updatable, bool Resettable, bool Secret, bool ReadOnly, bool Critical)
    {
        internal OptionSpec ToOptionSpec()
        {
            return new OptionSpec
            {
                Key = Key,
                Kind = UserHeadersConverter.ParseHeaderKind(Kind),
                Updatable = Updatable,
                Resettable = Resettable,
                Secret = Secret,
                ReadOnly = ReadOnly,
                Critical = Critical,
                DefaultValue = DefaultValue is null ? [] : [.. DefaultValue],
                Description = Description ?? string.Empty
            };
        }
    }

    /// <summary>The <c>options</c> member of a create body, left out when there is nothing to send.</summary>
    private static Dictionary<string, object>? CreateOptions(IReadOnlyDictionary<string, HeaderValue>? options)
    {
        return options is { Count: > 0 } ? OptionInputs.From(options) : null;
    }

    /// <summary>
    ///     PUT of the flat update body. A key the body leaves out keeps its value, a key in <c>reset</c> returns to
    ///     its default.
    /// </summary>
    private async Task PutUpdateAsync(string path, OptionsPatch patch, CancellationToken token)
    {
        var json = JsonSerializer.Serialize(patch.ToHttpBody(), _jsonSerializerOptions);
        var data = new StringContent(json, Encoding.UTF8, "application/json");
        var response = await _httpClient.PutAsync(path, data, token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }
    }

    /// <inheritdoc />
    public async Task<StatsResponse?> GetStatsAsync(CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync("/stats", token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<StatsResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);
        return null;
    }

    /// <inheritdoc />
    public async Task<ClusterMetadata?> GetClusterMetadataAsync(CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync("/cluster/metadata", token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<ClusterMetadata>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);

        return null;
    }

    /// <inheritdoc />
    public async Task<ClusterIdentity> GetClusterIdentityAsync(CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync("/cluster/identity", token);
        if (!response.IsSuccessStatusCode)
        {
            // A 404 is a server without the route, not a cluster without an identity.
            await HandleResponseAsync(response, shouldThrowOnGetNotFound: true);
        }

        return await response.Content.ReadFromJsonAsync<ClusterIdentity>(_jsonSerializerOptions, token)
               ?? throw new InvalidResponseException("The cluster identity answer is empty.");
    }

    /// <inheritdoc />
    public async Task RetireGeoOriginAsync(string origin, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(origin);

        // The URL parser resolves "." and ".." even when percent-encoded, so the request would hit another route.
        if (origin is "." or "..")
        {
            throw new ArgumentException("Geo origin must not be '.' or '..'.", nameof(origin));
        }

        using var content = new StringContent("{}", Encoding.UTF8, "application/json");
        var response = await _httpClient.PostAsync($"/geo/origins/{Uri.EscapeDataString(origin)}/retire", content,
            token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }
    }

    /// <inheritdoc />
    public async Task<MetadataChanges> GetMetadataChangesAsync(MetadataChangesQuery query,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        query.Validate();
        var response = await _httpClient.GetAsync($"/metadata/changes?{query.ToHttpQuery()}", token);
        if (!response.IsSuccessStatusCode)
        {
            // A 404 is a server without the route, not an empty answer.
            await HandleResponseAsync(response, shouldThrowOnGetNotFound: true);
        }

        return await response.Content.ReadFromJsonAsync<MetadataChanges>(_jsonSerializerOptions, token)
               ?? throw new InvalidResponseException("The metadata changes answer is empty.");
    }

    /// <inheritdoc />
    public async Task PingAsync(CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync("/ping", token);

        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }
    }

    /// <inheritdoc />
    public async Task<byte[]> GetSnapshotAsync(SnapshotCompression compression,
        IList<SystemSnapshotType> snapshotTypes, CancellationToken token = default)
    {
        // Rust serde uses default derive (PascalCase) for these enums, not snake_case.
        // We use .ToString() to produce PascalCase names matching Rust's serde expectations.
        var request = new
        {
            compression = compression.ToString(),
            snapshot_types = snapshotTypes.Select(t => t.ToString()).ToList()
        };
        var json = JsonSerializer.Serialize(request, _jsonSerializerOptions);
        var data = new StringContent(json, Encoding.UTF8, "application/json");

        var response = await _httpClient.PostAsync("/snapshot", data, token);

        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadAsByteArrayAsync(token);
        }

        await HandleResponseAsync(response);
        return [];
    }

    /// <summary>
    ///     This method is only supported in TCP protocol
    /// </summary>
    /// <param name="code">The numeric command code to send.</param>
    /// <param name="payload">The opaque request payload.</param>
    /// <param name="token">The cancellation token to cancel the operation.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    /// <exception cref="FeatureUnavailableException"></exception>
    public Task<byte[]> SendBinaryRequestAsync(uint code, byte[] payload, CancellationToken token = default)
    {
        throw new FeatureUnavailableException();
    }

    /// <summary>
    ///     This method is only supported in TCP protocol
    /// </summary>
    /// <param name="code">The numeric command code to send.</param>
    /// <param name="payload">The opaque request payload.</param>
    /// <param name="replicaId">The replica id that cluster metadata names.</param>
    /// <param name="token">The cancellation token to cancel the operation.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    /// <exception cref="FeatureUnavailableException"></exception>
    public Task<byte[]> SendBinaryRequestToReplicaAsync(uint code, byte[] payload, byte replicaId,
        CancellationToken token = default)
    {
        throw new FeatureUnavailableException();
    }

    /// <inheritdoc />
    public Task ConnectAsync(CancellationToken token = default)
    {
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task DisconnectAsync()
    {
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<ClientResponse>> GetClientsAsync(CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync("/clients", token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<IReadOnlyList<ClientResponse>>(_jsonSerializerOptions,
                       token)
                   ?? Array.Empty<ClientResponse>();
        }

        await HandleResponseAsync(response);
        return Array.Empty<ClientResponse>();
    }

    /// <inheritdoc />
    public async Task<ClientResponse?> GetClientByIdAsync(uint clientId, CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync($"/clients/{clientId}", token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<ClientResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);
        return null;
    }

    /// <summary>
    ///     This method is only supported in TCP protocol
    /// </summary>
    /// <param name="streamId">The identifier of the stream containing the topic (numeric ID or name).</param>
    /// <param name="topicId">The identifier of the topic (numeric ID or name).</param>
    /// <param name="groupId">The identifier of the consumer group to join (numeric ID or name).</param>
    /// <param name="token">The cancellation token to cancel the operation.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    /// <exception cref="FeatureUnavailableException"></exception>
    [Obsolete("This method is only supported in TCP protocol", true)]
    public Task JoinConsumerGroupAsync(Identifier streamId, Identifier topicId, Identifier groupId,
        CancellationToken token = default)
    {
        throw new FeatureUnavailableException();
    }

    /// <summary>
    ///     This method is only supported in TCP protocol
    /// </summary>
    /// <param name="streamId">The identifier of the stream containing the topic (numeric ID or name).</param>
    /// <param name="topicId">The identifier of the topic (numeric ID or name).</param>
    /// <param name="groupId">The identifier of the consumer group to leave (numeric ID or name).</param>
    /// <param name="token">The cancellation token to cancel the operation.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    /// <exception cref="FeatureUnavailableException"></exception>
    [Obsolete("This method is only supported in TCP protocol", true)]
    public Task LeaveConsumerGroupAsync(Identifier streamId, Identifier topicId, Identifier groupId,
        CancellationToken token = default)
    {
        throw new FeatureUnavailableException();
    }

    /// <inheritdoc />
    public async Task DeletePartitionsAsync(Identifier streamId, Identifier topicId, uint partitionsCount,
        CancellationToken token = default)
    {
        var response
            = await _httpClient.DeleteAsync(
                $"/streams/{streamId}/topics/{topicId}/partitions?partitions_count={partitionsCount}", token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }

        _groupState.InvalidateTopicDiscovery();
    }

    /// <summary>
    ///     This method is only supported in TCP protocol
    /// </summary>
    /// <param name="streamId">The identifier of the stream containing the topic (numeric ID or name).</param>
    /// <param name="topicId">The identifier of the topic containing the partition (numeric ID or name).</param>
    /// <param name="partitionId">The unique partition ID.</param>
    /// <param name="segmentsCount">The number of segments to delete.</param>
    /// <param name="token">The cancellation token to cancel the operation.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    /// <exception cref="FeatureUnavailableException"></exception>
    public Task DeleteSegmentsAsync(Identifier streamId, Identifier topicId, uint partitionId,
        uint segmentsCount, CancellationToken token = default)
    {
        throw new FeatureUnavailableException();
    }

    /// <inheritdoc />
    public async Task CreatePartitionsAsync(Identifier streamId, Identifier topicId, uint partitionsCount,
        CancellationToken token = default)
    {
        var json = JsonSerializer.Serialize(new CreatePartitionsRequest(partitionsCount), _jsonSerializerOptions);

        var data = new StringContent(json, Encoding.UTF8, "application/json");

        var response = await _httpClient.PostAsync($"/streams/{streamId}/topics/{topicId}/partitions", data, token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }

        _groupState.InvalidateTopicDiscovery();
    }

    /// <inheritdoc />
    public Task<Page<PartitionResponse>> GetPartitionsPageAsync(Identifier streamId, Identifier topicId,
        PageQuery query, CancellationToken token = default)
    {
        return GetPageAsync<PartitionResponse>($"/streams/{streamId}/topics/{topicId}/partitions",
            new NamedPageQuery { Page = query }, token);
    }

    /// <inheritdoc />
    public async Task<UserResponse?> GetUserAsync(Identifier userId, CancellationToken token = default)
    {
        //TODO - this doesn't work prob needs a custom json serializer
        var response = await _httpClient.GetAsync($"/users/{userId}", token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<UserResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);
        return null;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<UserResponse>> GetUsersAsync(CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync("/users", token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<IReadOnlyList<UserResponse>>(_jsonSerializerOptions, token)
                   ?? Array.Empty<UserResponse>();
        }

        await HandleResponseAsync(response);
        return Array.Empty<UserResponse>();
    }

    /// <inheritdoc />
    public Task<Page<UserResponse>> GetUsersPageAsync(NamedPageQuery query, CancellationToken token = default)
    {
        return GetPageAsync<UserResponse>("/users", query, token);
    }

    /// <inheritdoc />
    public async Task<UserResponse?> CreateUserAsync(string userName, string password, UserStatus status,
        Permissions? permissions = null, UserOptions? options = null, CancellationToken token = default)
    {
        var json = JsonSerializer.Serialize(new CreateUserRequest(userName, password, status, permissions,
            CreateOptions(options?.ToDictionary())), _jsonSerializerOptions);

        var content = new StringContent(json, Encoding.UTF8, "application/json");
        var response = await _httpClient.PostAsync("/users", content, token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<UserResponse>(_jsonSerializerOptions, token);
        }

        await HandleResponseAsync(response);
        return null;
    }

    /// <inheritdoc />
    public async Task DeleteUserAsync(Identifier userId, CancellationToken token = default)
    {
        var response = await _httpClient.DeleteAsync($"/users/{userId}", token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }
    }

    /// <inheritdoc />
    public async Task UpdateUserAsync(Identifier userId, UserUpdate update, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(update);
        await PutUpdateAsync($"/users/{userId}", update.ToPatch(), token);
    }

    /// <inheritdoc />
    public async Task UpdatePermissionsAsync(Identifier userId, Permissions? permissions = null,
        CancellationToken token = default)
    {
        var json = JsonSerializer.Serialize(new UpdateUserPermissionsRequest(permissions), _jsonSerializerOptions);
        var content = new StringContent(json, Encoding.UTF8, "application/json");
        var response = await _httpClient.PutAsync($"/users/{userId}/permissions", content, token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }
    }

    /// <inheritdoc />
    public async Task ChangePasswordAsync(Identifier userId, string currentPassword, string newPassword,
        CancellationToken token = default)
    {
        var json = JsonSerializer.Serialize(new ChangePasswordRequest(currentPassword, newPassword),
            _jsonSerializerOptions);
        var content = new StringContent(json, Encoding.UTF8, "application/json");
        var response = await _httpClient.PutAsync($"/users/{userId}/password", content, token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }
    }

    /// <inheritdoc />
    public async Task<AuthResponse?> LoginUserAsync(string userName, string password, CancellationToken token = default)
    {
        // TODO: Add binary protocol version
        var json = JsonSerializer.Serialize(new LoginUserRequest(userName, password, SdkVersion.Value, Context),
            _jsonSerializerOptions);

        var data = new StringContent(json, Encoding.UTF8, "application/json");

        var response = await _httpClient.PostAsync("users/login", data, token);
        if (response.IsSuccessStatusCode)
        {
            var authResponse = await response.Content.ReadFromJsonAsync<AuthResponse>(_jsonSerializerOptions, token);
            var jwtToken = authResponse!.AccessToken?.Token;
            if (!string.IsNullOrEmpty(authResponse!.AccessToken!.Token))
            {
                _httpClient.DefaultRequestHeaders.Authorization =
                    new AuthenticationHeaderValue("Bearer", jwtToken);
            }
            else
            {
                throw new Exception("The JWT token is missing.");
            }

            return authResponse;
        }

        await HandleResponseAsync(response);
        return null;
    }

    /// <inheritdoc />
    /// <remarks>
    ///     A token the server refuses as unauthenticated (code 40) has no session left to end, as after a password
    ///     change, so the logout holds and the token is dropped too. Any other 401, such as one from a proxy, still
    ///     fails. A client that holds no token still gets the refusal.
    /// </remarks>
    public async Task LogoutUserAsync(CancellationToken token = default)
    {
        var signedIn = _httpClient.DefaultRequestHeaders.Authorization is not null;
        var response = await _httpClient.DeleteAsync("users/logout", token);
        if (!response.IsSuccessStatusCode && !(signedIn && await IsUnauthenticatedAsync(response, token)))
        {
            await HandleResponseAsync(response);
        }

        _httpClient.DefaultRequestHeaders.Authorization = null;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<PersonalAccessTokenResponse>> GetPersonalAccessTokensAsync(
        CancellationToken token = default)
    {
        var response = await _httpClient.GetAsync("/personal-access-tokens", token);
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<IReadOnlyList<PersonalAccessTokenResponse>>(
                       _jsonSerializerOptions, token)
                   ?? Array.Empty<PersonalAccessTokenResponse>();
        }

        await HandleResponseAsync(response);
        return Array.Empty<PersonalAccessTokenResponse>();
    }

    /// <inheritdoc />
    public async Task<RawPersonalAccessToken?> CreatePersonalAccessTokenAsync(string name, TimeSpan? expiry = null,
        CancellationToken token = default)
    {
        var json = JsonSerializer.Serialize(
            new CreatePersonalAccessTokenRequest(name, DurationHelpers.ToDuration(expiry)), _jsonSerializerOptions);

        var content = new StringContent(json, Encoding.UTF8, "application/json");
        var response = await _httpClient.PostAsync("/personal-access-tokens", content, token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }

        return await response.Content.ReadFromJsonAsync<RawPersonalAccessToken>(_jsonSerializerOptions, token);
    }

    /// <inheritdoc />
    public async Task DeletePersonalAccessTokenAsync(string name, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(name);

        // The URL parser resolves "." and ".." even when percent-encoded, so the request would hit another route.
        if (name is "." or "..")
        {
            throw new ArgumentException("Personal access token name must not be '.' or '..'.", nameof(name));
        }

        var response = await _httpClient.DeleteAsync($"/personal-access-tokens/{Uri.EscapeDataString(name)}", token);
        if (!response.IsSuccessStatusCode)
        {
            await HandleResponseAsync(response);
        }
    }

    /// <inheritdoc />
    public async Task<AuthResponse?> LoginWithPersonalAccessTokenAsync(string token, CancellationToken ct = default)
    {
        var json = JsonSerializer.Serialize(new LoginWithPersonalAccessTokenRequest(token), _jsonSerializerOptions);

        var content = new StringContent(json, Encoding.UTF8, "application/json");
        var response = await _httpClient.PostAsync("/personal-access-tokens/login", content, ct);
        if (response.IsSuccessStatusCode)
        {
            var authResponse = await response.Content.ReadFromJsonAsync<AuthResponse>(_jsonSerializerOptions, ct);
            var jwtToken = authResponse!.AccessToken?.Token;
            if (!string.IsNullOrEmpty(authResponse!.AccessToken!.Token))
            {
                _httpClient.DefaultRequestHeaders.Authorization =
                    new AuthenticationHeaderValue("Bearer", jwtToken);
            }
            else
            {
                throw new Exception("The JWT token is missing.");
            }

            return authResponse;
        }

        await HandleResponseAsync(response);

        return null;
    }

    /// <summary>
    ///     Dispose the client.
    /// </summary>
    public void Dispose()
    {
        _httpClient.Dispose();
    }

    /// <inheritdoc />
    public void SubscribeConnectionEvents(Func<ConnectionStateChangedEventArgs, Task> callback)
    {
    }

    /// <inheritdoc />
    public void UnsubscribeConnectionEvents(Func<ConnectionStateChangedEventArgs, Task> callback)
    {
    }

    /// <inheritdoc />
    public IMessageEncryptor? MessageEncryptor { get; }

    /// <inheritdoc />
    public string GetCurrentAddress()
    {
        return _httpClient.BaseAddress?.ToString() ?? string.Empty;
    }

    /// <summary>
    ///     Resolves balanced and message-key partitioning to an explicit partition id, mirroring the TCP client.
    ///     Server-side balanced resolution races partition-count changes (a send right after CreatePartitions can
    ///     land on a stale round-robin cycle), so the client picks the partition and sends it explicitly.
    /// </summary>
    private async ValueTask<Partitioning> ResolvePartitioningAsync(Identifier streamId, Identifier topicId,
        Partitioning partitioning, CancellationToken token)
    {
        var key = new TopicKey(streamId, topicId);
        var partitionCount = _groupState.PartitionCount(key)
                             ?? (await DiscoverTopicAsync(streamId, topicId, token)).PartitionsCount;

        if (partitionCount == 0)
        {
            throw new IggyInvalidStatusCodeException((int)HttpStatusCode.NotFound,
                $"Topic {topicId} in stream {streamId} has no partitions to resolve the message to.", true);
        }

        var partition = partitioning.Kind switch
        {
            Enums.Partitioning.Balanced => _groupState.NextBalancedPartition(key, partitionCount),
            Enums.Partitioning.MessageKey => XxHash32.HashToUInt32(partitioning.Bytes) % partitionCount,
            _ => throw new FeatureUnavailableException()
        };

        return Partitioning.PartitionId(partition);
    }

    /// <summary>
    ///     Caches what the topic details report of the topic's partitions: the count for client-side partitioning
    ///     and the contexts for sends, as <c>set_topic_partitions</c> in
    ///     <c>core/common/src/consumer_group_client_state.rs</c> does.
    /// </summary>
    private async Task<TopicResponse> DiscoverTopicAsync(Identifier streamId, Identifier topicId,
        CancellationToken token)
    {
        var topic = await GetTopicByIdAsync(streamId, topicId, token)
                    ?? throw new IggyInvalidStatusCodeException((int)HttpStatusCode.NotFound,
                        $"Topic {topicId} was not found in stream {streamId}.", true);
        var key = new TopicKey(streamId, topicId);
        _groupState.SetPartitionCount(key, topic.PartitionsCount);
        foreach (var partition in topic.Partitions ?? [])
        {
            // A server that reports no context leaves it zero, and a zero context is refused with status 87. A send
            // without one is served under the context the server captures.
            if (partition.Context.Incarnation != 0)
            {
                _groupState.SetSendContext(key, partition.Id, partition.Context);
            }
        }

        return topic;
    }

    private async Task<PartitionContext?> DiscoverSendContextAsync(Identifier streamId, Identifier topicId,
        uint partitionId, CancellationToken token)
    {
        await DiscoverTopicAsync(streamId, topicId, token);
        return _groupState.SendContext(new TopicKey(streamId, topicId), partitionId);
    }

    private void DecryptMessages(IReadOnlyList<MessageResponse> messages, uint partitionId)
    {
        foreach (var message in messages)
        {
            byte[] payload;
            byte[]? rawHeaders = null;
            try
            {
                payload = Decrypt(MessageEncryptor!, message.Payload);
                if (message.RawUserHeaders is { Length: > 0 })
                {
                    rawHeaders = Decrypt(MessageEncryptor!, message.RawUserHeaders);
                }
            }
            catch (Exception ex)
            {
                throw new MessageDecryptionException(message.Header.Offset, partitionId, ex);
            }

            message.Payload = payload;
            message.Header = message.Header with { PayloadLength = payload.Length };

            if (rawHeaders is not null)
            {
                message.RawUserHeaders = rawHeaders;
                message.Header = message.Header with { UserHeadersLength = rawHeaders.Length };
            }
        }
    }

    /// <summary>
    ///     Builds an encrypted copy of <paramref name="message" /> for the send path, leaving the caller's
    ///     instance untouched with its plaintext payload. HTTP serializes messages to JSON, so it needs
    ///     standalone ciphertext arrays rather than a slice of a wire buffer.
    /// </summary>
    internal static Message EncryptCopy(Message message, IMessageEncryptor encryptor)
    {
        var payload = Encrypt(encryptor, message.Payload.Span);
        var copy = new Message
        {
            Header = message.Header with { PayloadLength = payload.Length },
            Payload = payload
        };

        if (!message.RawUserHeaders.IsEmpty)
        {
            var rawUserHeaders = Encrypt(encryptor, message.RawUserHeaders.Span);
            copy.RawUserHeaders = rawUserHeaders;
            copy.Header = copy.Header with { UserHeadersLength = rawUserHeaders.Length };
        }
        else if (message.UserHeaders is { Count: > 0 })
        {
            var length = TcpContracts.HeadersByteLength(message.UserHeaders);
            var scratch = ArrayPool<byte>.Shared.Rent(length);
            try
            {
                TcpContracts.WriteHeadersTo(scratch.AsSpan(0, length), message.UserHeaders);
                var rawUserHeaders = Encrypt(encryptor, scratch.AsSpan(0, length));
                copy.RawUserHeaders = rawUserHeaders;
                copy.Header = copy.Header with { UserHeadersLength = rawUserHeaders.Length };
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(scratch, true);
            }
        }

        return copy;
    }

    private static byte[] Encrypt(IMessageEncryptor encryptor, ReadOnlySpan<byte> data)
    {
        var ciphertext = new byte[encryptor.GetMaxEncryptedLength(data.Length)];
        var written = encryptor.Encrypt(data, ciphertext);
        if (written != ciphertext.Length)
        {
            Array.Resize(ref ciphertext, written);
        }

        return ciphertext;
    }

    private static byte[] Decrypt(IMessageEncryptor encryptor, ReadOnlySpan<byte> data)
    {
        var plaintext = new byte[encryptor.GetMaxDecryptedLength(data.Length)];
        var written = encryptor.Decrypt(data, plaintext);
        if (written != plaintext.Length)
        {
            Array.Resize(ref plaintext, written);
        }

        return plaintext;
    }

    /// <summary>
    ///     Reads one page of a list route, <c>{"items": [...], "next": "pg1_..."}</c>. The query always holds the limit,
    ///     so the server answers one page and not the bare array of the whole list.
    /// </summary>
    private async Task<Page<T>> GetPageAsync<T>(string path, NamedPageQuery query, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(query);
        query.Validate();
        var response = await _httpClient.GetAsync($"{path}?{query.ToHttpQuery()}", token);
        if (!response.IsSuccessStatusCode)
        {
            // A 404 is the not-found error of a missing stream or topic, which TCP raises too. It is not an empty page.
            await HandleResponseAsync(response, shouldThrowOnGetNotFound: true);
        }

        return await response.Content.ReadFromJsonAsync<Page<T>>(_jsonSerializerOptions, token)
               ?? throw new InvalidResponseException("The list page answer is empty.");
    }

    private async Task HandleResponseAsync(HttpResponseMessage response, bool shouldThrowOnGetNotFound = false)
    {
        if (response.IsSuccessStatusCode)
        {
            return;
        }

        if (response.RequestMessage!.Method == HttpMethod.Get && response.StatusCode == HttpStatusCode.NotFound &&
            !shouldThrowOnGetNotFound)
        {
            return;
        }

        // A charset that .NET does not know makes ReadAsStringAsync throw, so the body is read as UTF-8, the
        // encoding of the server's JSON.
        var body = await response.Content.ReadAsByteArrayAsync();
        var err = Encoding.UTF8.GetString(body);
        ErrorResponse? errorModel = null;
        try
        {
            errorModel = JsonSerializer.Deserialize<ErrorResponse>(err, _jsonSerializerOptions);
        }
        catch (JsonException)
        {
            // A gateway or proxy error body is not the server's JSON schema. The raw text still travels in
            // the exception message.
        }

        var id = errorModel?.Id ?? -1;
        // Only the server's 507 proves that the partition committed nothing of a write, so a body that names 4109
        // under another status, or that is not the server's refusal, names no error.
        if (id == VsrError.FREE_SPACE_RESERVE_REACHED
            && (response.StatusCode != HttpStatusCode.InsufficientStorage
                || !TransientHttpRetryHandler.IsFreeSpaceRefusal(body)))
        {
            id = -1;
        }

        var error = new IggyInvalidStatusCodeException(id, err, true);
        if (error.StatusCode == VsrError.REQUEST_TOO_OLD)
        {
            // The server no longer knows whether the request committed, so a resend could duplicate it.
            throw new VsrRequestOutcomeUnknownException(error);
        }

        throw error;
    }

    private async Task<bool> IsUnauthenticatedAsync(HttpResponseMessage response, CancellationToken token)
    {
        if (response.StatusCode != HttpStatusCode.Unauthorized)
        {
            return false;
        }

        var body = await response.Content.ReadAsStringAsync(token);
        try
        {
            var error = JsonSerializer.Deserialize<ErrorResponse>(body, _jsonSerializerOptions);
            return error?.Id == VsrError.UNAUTHENTICATED;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static string CreateUrl(ref MessageRequestInterpolationHandler message)
    {
        return message.ToString();
    }

    /// <summary>
    ///     A partition as a call spells its stream and topic, with the incarnation of its context when it has one.
    ///     HTTP has no id independent of the spelling, so a block covers a later call with the same spelling, or one
    ///     whose context names the same incarnation.
    /// </summary>
    private readonly record struct ProgressKey(string Stream, string Topic, uint Partition, ulong? Incarnation);
}
