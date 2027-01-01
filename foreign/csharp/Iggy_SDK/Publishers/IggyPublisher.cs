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

using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.IggyClient;
using Apache.Iggy.Messages;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Apache.Iggy.Publishers;

/// <summary>
///     High-level publisher for sending messages to Iggy streams and topics.
///     Supports background message batching, automatic retry, encryption, and stream/topic auto-creation.
/// </summary>
public partial class IggyPublisher : IAsyncDisposable
{
    private readonly SemaphoreSlim _initGate = new(1, 1);
    private readonly ILogger<IggyPublisher> _logger;
    private int _disposeState;

    /// <summary>
    ///     Gets the identifier of the stream this publisher sends messages to.
    /// </summary>
    public Identifier StreamId => Config.StreamId;

    /// <summary>
    ///     Gets the identifier of the topic this publisher sends messages to.
    /// </summary>
    public Identifier TopicId => Config.TopicId;

    /// <summary>
    ///     Gets the background processor, when background sending is enabled. Exposed so the typed publisher can
    ///     queue values directly onto it.
    /// </summary>
    private protected BackgroundMessageProcessor? BackgroundProcessor { get; }

    /// <summary>Gets the underlying client, for derived publishers' direct (non-background) send paths.</summary>
    private protected IIggyClient Client { get; }

    /// <summary>Gets the publisher configuration, for derived publishers.</summary>
    private protected IggyPublisherConfig Config { get; }

    /// <summary>Gets a value indicating whether <see cref="InitAsync" /> has completed.</summary>
    private protected bool IsInitialized { get; private set; }

    internal int BackgroundStartCount => BackgroundProcessor?.StartCount ?? 0;

    /// <summary>
    ///     Initializes a new instance of the <see cref="IggyPublisher" /> class.
    /// </summary>
    /// <param name="client">The Iggy client to use for communication.</param>
    /// <param name="config">Publisher configuration settings.</param>
    /// <param name="logger">Logger instance for diagnostic output.</param>
    public IggyPublisher(IIggyClient client, IggyPublisherConfig config, ILogger<IggyPublisher> logger)
    {
        ArgumentNullException.ThrowIfNull(config);
        config.ValidateRetrySettings();

        Client = client;
        Config = config;
        _logger = logger;

        if (Config.EnableBackgroundSending)
        {
            LogInitializingBackgroundSending(Config.BackgroundQueueCapacity, Config.BackgroundBatchSize);

            var loggerFactory = config.LoggerFactory ?? NullLoggerFactory.Instance;
            BackgroundProcessor = new BackgroundMessageProcessor(client, config, loggerFactory);
        }
    }

    /// <summary>
    ///     Disposes the publisher, stops the background processor if running,
    ///     and logs out and disposes the client if it was created by the publisher.
    /// </summary>
    /// <remarks>
    ///     With background sending, disposal waits up to five seconds until the event handlers processed the queued
    ///     events, and drops the events that are still queued after that.
    ///     <para>
    ///         Do not await this in a handler of <see cref="SubscribeOnBackgroundError" /> or
    ///         <see cref="SubscribeOnMessageBatchFailed" />: disposal then waits for that handler until the five seconds
    ///         end, and drops the other queued events.
    ///     </para>
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeState, 1) == 1)
        {
            return;
        }

        LogDisposingPublisher();

        try
        {
            if (BackgroundProcessor != null)
            {
                await BackgroundProcessor.DisposeAsync();
            }
        }
        finally
        {
            if (Config.CreateIggyClient)
            {
                try
                {
                    try
                    {
                        if (IsInitialized)
                        {
                            await Client.LogoutUserAsync();
                        }
                    }
                    finally
                    {
                        Client.Dispose();
                    }
                }
                catch (Exception e)
                {
                    LogFailedToLogoutOrDispose(e);
                }
            }
        }

        LogPublisherDisposed();
    }

    /// <summary>
    ///     Subscribe to background error events. A queued message whose serializer throws at flush time is dropped
    ///     and surfaced here, carrying the original values in
    ///     <see cref="PublisherErrorEventArgs.DroppedValues" />; transport and encryption failures are reported via
    ///     <see cref="SubscribeOnMessageBatchFailed" /> instead.
    /// </summary>
    /// <param name="handler">The handler to invoke on background errors</param>
    public void SubscribeOnBackgroundError(Func<PublisherErrorEventArgs, Task> handler)
    {
        BackgroundProcessor?.SubscribeOnBackgroundError(handler);
    }

    /// <summary>
    ///     Unsubscribe from background error events
    /// </summary>
    /// <param name="handler">The handler to invoke on background errors</param>
    public void UnsubscribeOnBackgroundError(Func<PublisherErrorEventArgs, Task> handler)
    {
        BackgroundProcessor?.UnsubscribeOnBackgroundError(handler);
    }

    /// <summary>
    ///     Subscribe to message batch failed events, raised when a batch fails to send over the transport or to
    ///     encrypt, with a snapshot of the messages. An unknown outcome or a final refusal ends the batch immediately.
    ///     A new send after an unknown outcome can duplicate a committed write.
    ///     Serializer drops are reported via <see cref="SubscribeOnBackgroundError" /> instead.
    /// </summary>
    /// <param name="handler">The handler to invoke on message batch failures</param>
    public void SubscribeOnMessageBatchFailed(Func<MessageBatchFailedEventArgs, Task> handler)
    {
        BackgroundProcessor?.SubscribeOnMessageBatchFailed(handler);
    }

    /// <summary>
    ///     Unsubscribe from message batch failed events
    /// </summary>
    /// <param name="handler">The handler to invoke on message batch failures</param>
    public void UnsubscribeOnMessageBatchFailed(Func<MessageBatchFailedEventArgs, Task> handler)
    {
        BackgroundProcessor?.UnsubscribeOnMessageBatchFailed(handler);
    }

    /// <summary>
    ///     Initializes the publisher by authenticating, ensuring stream and topic exist,
    ///     and starting the background processor if enabled.
    /// </summary>
    /// <param name="ct">Cancellation token to cancel initialization.</param>
    /// <exception cref="ObjectDisposedException">Thrown when the publisher has already been disposed.</exception>
    /// <exception cref="StreamNotFoundException">Thrown when the stream doesn't exist and auto-creation is disabled.</exception>
    /// <exception cref="TopicNotFoundException">Thrown when the topic doesn't exist and auto-creation is disabled.</exception>
    public async Task InitAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeState) != 0, this);
        if (IsInitialized)
        {
            LogPublisherAlreadyInitialized();
            return;
        }

        await _initGate.WaitAsync(ct);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeState) != 0, this);
            if (IsInitialized)
            {
                LogPublisherAlreadyInitialized();
                return;
            }

            await Client.ConnectAsync(ct);

            LogInitializingPublisher(Config.StreamId, Config.TopicId);
            if (!string.IsNullOrEmpty(Config.Login) && !Config.CreateIggyClient)
            {
                await Client.LoginUserAsync(Config.Login, Config.Password, ct);
                LogUserLoggedIn(Config.Login);
            }

            await CreateStreamIfNeededAsync(ct);
            await CreateTopicIfNeededAsync(ct);

            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeState) != 0, this);
            if (Config.EnableBackgroundSending)
            {
                BackgroundProcessor?.Start();
                LogBackgroundSendingStarted();
            }

            IsInitialized = true;
            LogPublisherInitialized();
        }
        finally
        {
            _initGate.Release();
        }
    }

    /// <summary>
    ///     Creates the stream if it doesn't exist and auto-creation is enabled in the configuration.
    /// </summary>
    /// <param name="ct">Cancellation token to cancel the operation.</param>
    /// <exception cref="StreamNotFoundException">Thrown when the stream doesn't exist and auto-creation is disabled.</exception>
    private async Task CreateStreamIfNeededAsync(CancellationToken ct)
    {
        if (await Client.GetStreamByIdAsync(Config.StreamId, ct) != null)
        {
            LogStreamAlreadyExists(Config.StreamId);
            return;
        }

        if (!Config.CreateStream || string.IsNullOrEmpty(Config.StreamName))
        {
            LogStreamDoesNotExist(Config.StreamId);
            throw new StreamNotFoundException(Config.StreamId);
        }

        LogCreatingStream(Config.StreamId, Config.StreamName);

        if (Config.StreamId.Kind is IdKind.String)
        {
            await Client.CreateStreamAsync(Config.StreamId.GetString(), token: ct);
        }
        else
        {
            await Client.CreateStreamAsync(Config.StreamName, token: ct);
        }

        LogStreamCreated(Config.StreamId);
    }

    /// <summary>
    ///     Creates the topic if it doesn't exist and auto-creation is enabled in the configuration.
    /// </summary>
    /// <param name="ct">Cancellation token to cancel the operation.</param>
    /// <exception cref="TopicNotFoundException">Thrown when the topic doesn't exist and auto-creation is disabled.</exception>
    private async Task CreateTopicIfNeededAsync(CancellationToken ct)
    {
        if (await Client.GetTopicByIdAsync(Config.StreamId, Config.TopicId, ct) != null)
        {
            LogTopicAlreadyExists(Config.TopicId, Config.StreamId);
            return;
        }

        if (!Config.CreateTopic || string.IsNullOrEmpty(Config.TopicName))
        {
            LogTopicDoesNotExist(Config.TopicId, Config.StreamId);
            throw new TopicNotFoundException(Config.TopicId, Config.StreamId);
        }

        LogCreatingTopic(Config.TopicId, Config.TopicName, Config.StreamId);

        var options = new TopicOptions
        {
            CompressionAlgorithm = Config.TopicCompressionAlgorithm == CompressionAlgorithm.None
                ? null
                : Config.TopicCompressionAlgorithm,
            MessageExpiry = Config.TopicMessageExpiry,
            MaxTopicSize = Config.TopicMaxTopicSize
        };
        var topicName = Config.TopicId.Kind is IdKind.String ? Config.TopicId.GetString() : Config.TopicName;
        await Client.CreateTopicAsync(Config.StreamId, topicName, Config.TopicPartitionsCount, options, ct);

        LogTopicCreated(Config.TopicId, Config.StreamId);
    }

    /// <summary>
    ///     Sends a collection of messages to the configured stream and topic.
    ///     If background sending is enabled, messages are queued for asynchronous processing.
    ///     Otherwise, messages are sent immediately.
    /// </summary>
    /// <remarks>
    ///     When the client is configured with an encryptor, payloads (and user headers) are encrypted at the wire
    ///     boundary while the outgoing buffer is serialized: the caller's <see cref="Message" /> instances are never
    ///     mutated and keep their plaintext. A retry re-encrypts from the plaintext with a fresh nonce.
    ///     <para>
    ///         With background sending enabled this overload queues the message references (not a payload copy),
    ///         so a payload backed by caller-owned pooled memory must stay valid until
    ///         <see cref="WaitUntilAllSendsAsync" /> returns. To queue a <see cref="RentedMessageBatch" />, call
    ///         <see cref="SendAsync(RentedMessageBatch, CancellationToken)" /> instead of passing
    ///         <see cref="RentedMessageBatch.Messages" /> here and disposing the batch before the drain completes.
    ///     </para>
    /// </remarks>
    /// <param name="messages">The messages to send.</param>
    /// <param name="ct">Cancellation token to cancel the send operation.</param>
    /// <returns>
    ///     Commit confirmations for a direct send. Empty when background sending is enabled: the
    ///     processor merges queued batches, so no 1:1 mapping to this call exists.
    /// </returns>
    /// <exception cref="PublisherNotInitializedException">Thrown when attempting to send before initialization.</exception>
    public async Task<SendMessagesResponse> SendMessagesAsync(IList<Message> messages, CancellationToken ct = default)
    {
        if (!IsInitialized)
        {
            LogSendBeforeInitialization();
            throw new PublisherNotInitializedException();
        }

        if (messages.Count == 0)
        {
            return SendMessagesResponse.Empty;
        }

        if (Config.EnableBackgroundSending && BackgroundProcessor != null)
        {
            LogQueuingMessages(messages.Count);
            // Snapshot so a caller mutating the list after enqueue cannot change the batch read at flush time.
            return await SendReadyAsync(messages.ToArray(), null, ct);
        }

        var response = await SendReadyAsync(messages, null, ct);
        LogSuccessfullySentMessages(messages.Count);
        return response;
    }

    /// <summary>
    ///     Sends a <see cref="RentedMessageBatch" />, taking ownership of it: its pooled buffer is returned to the
    ///     pool once the batch has been sent (immediately, or after the background flush). The caller must not
    ///     dispose the batch.
    /// </summary>
    /// <param name="batch">The rented batch to send.</param>
    /// <param name="ct">Cancellation token to cancel the send operation.</param>
    /// <returns>
    ///     Commit confirmations for a direct send; empty when background sending is enabled.
    /// </returns>
    /// <exception cref="PublisherNotInitializedException">Thrown when attempting to send before initialization.</exception>
    public async Task<SendMessagesResponse> SendAsync(RentedMessageBatch batch, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(batch);

        if (!IsInitialized)
        {
            // Ownership already transferred; release the pooled buffer before failing.
            batch.Dispose();
            LogSendBeforeInitialization();
            throw new PublisherNotInitializedException();
        }

        IList<Message> messages = batch.Messages;
        if (messages.Count == 0)
        {
            batch.Dispose();
            return SendMessagesResponse.Empty;
        }

        return await SendReadyAsync(messages, batch, ct);
    }

    // Background: queued as one unit, owner disposed after its flush. Direct: sent now, owner disposed after.
    private async Task<SendMessagesResponse> SendReadyAsync(IList<Message> messages, IDisposable? owner,
        CancellationToken ct)
    {
        if (Config.EnableBackgroundSending && BackgroundProcessor != null)
        {
            await BackgroundProcessor.EnqueueAsync(new ReadyUnit(messages, owner), ct);
            return SendMessagesResponse.Empty;
        }

        try
        {
            return await Client.SendMessagesAsync(Config.StreamId, Config.TopicId, Config.Partitioning, messages, ct);
        }
        finally
        {
            owner?.Dispose();
        }
    }

    /// <summary>
    ///     Waits until all queued messages have been sent by the background processor.
    ///     Only applicable when background sending is enabled. Returns immediately otherwise.
    /// </summary>
    /// <remarks>
    ///     Flushing is gated on the connection being authenticated, so while the client is disconnected this waits
    ///     until the connection recovers (or <paramref name="ct" /> fires) - with the default token, potentially
    ///     forever. Pass a token with a timeout if the wait must be bounded.
    ///     <para>
    ///         Do not race this with <see cref="DisposeAsync" />: disposing the publisher discards any still-queued
    ///         messages, and a concurrent wait then throws <see cref="OperationCanceledException" /> rather than
    ///         reporting a clean drain. Await this to completion before disposing.
    ///     </para>
    /// </remarks>
    /// <param name="ct">Cancellation token to cancel the wait operation.</param>
    public async Task WaitUntilAllSendsAsync(CancellationToken ct = default)
    {
        if (!Config.EnableBackgroundSending || BackgroundProcessor == null)
        {
            return;
        }

        LogWaitingForPendingMessages();

        await BackgroundProcessor.WaitForDrainAsync(ct);

        LogAllPendingMessagesSent();
    }
}
