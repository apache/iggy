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

using Apache.Iggy.Encryption;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;

namespace Apache.Iggy.IggyClient;

/// <summary>
///     Defines the primary client interface for interacting with an Iggy message streaming platform.
///     Combines all functional interfaces including publishing, streaming, consuming, user management, and system
///     operations.
/// </summary>
public interface IIggyClient : IIggyPublisher, IIggyStream, IIggyTopic, IIggyConsumer, IIggyOffset, IIggyConsumerGroup,
    IIggySystem, IIggyPartition, IIggySegment, IIggyUsers, IIggyPersonalAccessToken, IDisposable
{
    /// <summary>
    ///     Gets the current connection state of the client.
    /// </summary>
    /// <remarks>
    ///     Defaults to <see cref="ConnectionState.Authenticated" /> so existing implementations keep compiling.
    ///     HTTP clients always report <see cref="ConnectionState.Authenticated" />, including before login and after
    ///     logout.
    /// </remarks>
    ConnectionState State => ConnectionState.Authenticated;

    /// <summary>
    ///     The message encryptor configured on this client, or null when encryption is disabled. When set, the client
    ///     encrypts on send and decrypts on poll for the whole connection. Defaults to null so existing
    ///     implementations keep compiling.
    /// </summary>
    IMessageEncryptor? MessageEncryptor => null;

    /// <summary>
    ///     Subscribes to connection state change events.
    /// </summary>
    /// <remarks>
    ///     The callback will be invoked whenever the connection state changes (connected, disconnected, reconnecting, etc.).
    ///     Multiple callbacks can be registered for the same event. <see cref="State" /> is updated before the event is
    ///     queued, and each subscriber receives events in order on its own queue so one slow subscriber cannot stall
    ///     state transitions or other subscribers.
    /// </remarks>
    /// <param name="callback">The method to be invoked when a connection state change occurs.</param>
    void SubscribeConnectionEvents(Func<ConnectionStateChangedEventArgs, Task> callback);

    /// <summary>
    ///     Unsubscribes from connection state change events.
    /// </summary>
    /// <remarks>
    ///     Removes a previously registered callback from connection state change notifications.
    /// </remarks>
    /// <param name="callback">The method previously registered for connection event notifications to be removed.</param>
    void UnsubscribeConnectionEvents(Func<ConnectionStateChangedEventArgs, Task> callback);

    /// <summary>
    ///     Gets the current address of the client.
    /// </summary>
    /// <returns>The current address of the client.</returns>
    string GetCurrentAddress();

    /// <summary>
    ///     Sends a command code with a payload and returns the raw response bytes.
    /// </summary>
    /// <remarks>
    ///     Session-control codes and the deferred codes (PollMessagesDeferred, CancelDeferredRequest and FetchMessages)
    ///     are rejected with an invalid-command error. A deferred poll or a fetch
    ///     goes through the typed calls of <see cref="IIggyConsumer" />, which own its deadline and its cancel.
    ///     HTTP clients report that this operation is unavailable.
    /// </remarks>
    /// <param name="code">The numeric command code to send.</param>
    /// <param name="payload">The request payload.</param>
    /// <param name="token">The cancellation token to cancel the operation.</param>
    /// <returns>A task that represents the asynchronous operation and returns the raw response payload bytes.</returns>
    Task<byte[]> SendBinaryRequestAsync(uint code, byte[] payload, CancellationToken token = default);

    /// <summary>
    ///     Sends a command code with a payload to the replica with the given id and returns its raw response bytes.
    /// </summary>
    /// <remarks>
    ///     The replica id is the one that cluster metadata names for the node. Every node answers non-replicated
    ///     commands such as GetStats from its own state, so this reads the state of the chosen node. The request carries
    ///     the metadata watermark of the session. Replicated commands, PollMessages, GetConsumerOffset, session-control
    ///     and deferred codes are rejected with an invalid-command error before anything is sent. An id that cluster metadata does not name
    ///     after one read of it fails with an invalid-identifier error. A replica that cannot be reached, or that answers
    ///     with TransientNotAccepted, is asked again until the request timeout. Any other refusal, NotPrimary included, is
    ///     returned and never sent to another replica. HTTP clients report that this operation is unavailable.
    /// </remarks>
    /// <param name="code">The numeric command code to send.</param>
    /// <param name="payload">The request payload.</param>
    /// <param name="replicaId">The replica id that cluster metadata names.</param>
    /// <param name="token">The cancellation token to cancel the operation.</param>
    /// <returns>A task that represents the asynchronous operation and returns the raw response payload bytes.</returns>
    Task<byte[]> SendBinaryRequestToReplicaAsync(uint code, byte[] payload, byte replicaId,
        CancellationToken token = default);

    /// <summary>
    ///     Replays a retained operation within one timeout. Success proves commit; a proved business rejection
    ///     returns its original error and frees the lane. An unknown outcome keeps the operation retained.
    /// </summary>
    /// <remarks>
    ///     The client keeps the proved outcomes of its last
    ///     <see cref="Configuration.IggyClientConfigurator.MaxPendingOperations" /> replays, also across a session
    ///     reset. A later resolve of the operation returns the same outcome without a request, also when an
    ///     <see cref="Consumers.IggyConsumer" /> offset write, a background <see cref="Publishers.IggyPublisher" />
    ///     send or another caller of this client replayed it first. <see cref="VsrOperationNotRetainedException" />
    ///     means that the outcome is unknown and this client can no longer recover it: a session reset or an abandon
    ///     dropped the operation before a replay proved its outcome, or that outcome aged out.
    ///     An uncertain committing poll or fetch instead throws <see cref="VsrFetchProgressUncertainException" />
    ///     without I/O. Its recovery id cannot prove completion by replay or offset inspection.
    /// </remarks>
    Task ResolveOperationAsync(ulong operationId, TimeSpan timeout, CancellationToken token = default) =>
        Task.FromException(new FeatureUnavailableException());

    /// <summary>
    ///     Releases a retained operation without determining whether it committed, and frees its place in
    ///     <see cref="Configuration.IggyClientConfigurator.MaxPendingOperations" /> at once. A replay of the
    ///     operation that is already running is not canceled. It keeps the lane until it ends, so later mutations of
    ///     the lane still wait behind it, and the client keeps the outcome it proves for
    ///     <see cref="ResolveOperationAsync" />.
    ///     For an uncertain committing poll or fetch, this releases every affected partition locally and accepts
    ///     that the old server request may still commit. It does not cancel or fence that request.
    /// </summary>
    Task AbandonOperationAsync(ulong operationId) => Task.FromException(new FeatureUnavailableException());
}
