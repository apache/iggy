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

using System.Net.Sockets;
using System.Security.Authentication;
using Apache.Iggy.Configuration;
using Apache.Iggy.Contracts;
using Apache.Iggy.Enums;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Mappers;
using Apache.Iggy.Utils;
using Apache.Iggy.Vsr;
using Microsoft.Extensions.Logging;

namespace Apache.Iggy.IggyClient.Implementations;

public sealed partial class TcpMessageStream
{
    private const int MaxConcurrentReplicaDials = 4;
    private const int MaxReconnectBackoffMs = 10_000;
    private readonly Dictionary<byte, ReplicaSlot> _replicaLinks = [];
    private readonly SemaphoreSlim _replicaDials = new(MaxConcurrentReplicaDials, MaxConcurrentReplicaDials);
    private byte? _metadataReplica;
    private bool _clustered;
    private bool RecoveryActive => _sessionRecoveryCancellation is { IsCancellationRequested: false };
    private ulong? _pendingRecoveryGeneration;
    private TaskCompletionSource _replicaChanged = new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal Func<Task>? BeforeRecoveryExitHook;

    private sealed class ReplicaSlot(byte replicaId, string endpoint, ulong generation)
    {
        internal readonly byte ReplicaId = replicaId;
        internal readonly string Endpoint = endpoint;
        internal readonly ulong Generation = generation;
        internal readonly CancellationTokenSource Lifetime = new();
        internal VsrConnection? Connection;
        internal Task? Heartbeat;
        internal Exception? Failure;
        internal bool Attached;
        internal bool DialFailed;
        internal bool RetriesExhausted;
        internal int ConsecutiveHeartbeatMisses;
    }

    private void InstallReplicaLinksLocked(ulong generation)
    {
        _metadataReplica = _rosterLeader;
        var endpoints = _replicaEndpoints;
        var single = !_clustered && endpoints.Count == 1;
        foreach (var slot in _replicaLinks.Values.ToArray())
        {
            if (!endpoints.TryGetValue(slot.ReplicaId, out var endpoint) || endpoint != slot.Endpoint
                || _consensusSession.LinkGeneration(slot.Generation) is null
                || (slot.Failure is not null && !slot.RetriesExhausted))
            {
                _replicaLinks.Remove(slot.ReplicaId);
                slot.Lifetime.Cancel();
                slot.Connection?.Dispose();
            }
        }
        foreach (var (replicaId, endpoint) in endpoints)
        {
            if (_replicaLinks.ContainsKey(replicaId))
            {
                continue;
            }
            var slot = new ReplicaSlot(replicaId, endpoint, generation);
            // With one node in the roster, the bootstrap reaches that node, because no other one serves TCP.
            if (_connection is { IsReady: true, SessionBound: true } bootstrap
                && (single || ServerAddress.IsSame(endpoint, _connectedAddress)))
            {
                slot.Connection = bootstrap;
                slot.Attached = true;
            }
            _replicaLinks.Add(replicaId, slot);
            _ = Task.Run(() => RunReplicaLinkAsync(slot));
        }
        if (_metadataReplica is { } primary && endpoints.TryGetValue(primary, out var metadataEndpoint))
        {
            _currentAddress = metadataEndpoint;
        }
        NotifyReplicaChange();
    }

    private async Task RunReplicaLinkAsync(ReplicaSlot slot)
    {
        var token = slot.Lifetime.Token;
        var attempts = 0;
        var first = true;
        var exhausted = false;
        try
        {
            while (!token.IsCancellationRequested && !_disposed && _consensusSession.LinkGeneration(slot.Generation) is not null)
            {
                if (slot.Connection is { } existing)
                {
                    await existing.Closed.WaitAsync(token);
                    if (IsSessionFailure(existing.Failure))
                    {
                        ScheduleSessionRecovery(slot.Generation);
                        return;
                    }
                    lock (_pollRoutingGate)
                    {
                        slot.Connection = null;
                    }
                    first = false;
                }
                if (!first)
                {
                    if (!_configuration.ReconnectionSettings.Enabled
                        || _configuration.ReconnectionSettings.MaxRetries > 0
                        && attempts >= _configuration.ReconnectionSettings.MaxRetries)
                    {
                        exhausted = true;
                        return;
                    }
                    await Task.Delay(ReconnectDelay(attempts), token);
                    attempts++;
                }
                first = false;
                VsrConnection? connection = null;
                try
                {
                    await _replicaDials.WaitAsync(token);
                    try
                    {
                        connection = await DialReplicaAsync(slot.Endpoint, token);
                        if (_consensusSession.BindSnapshot() is not { } credentials)
                        {
                            connection.Dispose();
                            connection = null;
                            return;
                        }
                        var binding = await BindSessionAsync(connection, credentials.ClientId, credentials.Session,
                            token, secret: credentials.BindSecret);
                        if (binding.Error is { } error)
                        {
                            throw error;
                        }
                        binding.Response!.Dispose();
                    }
                    finally
                    {
                        _replicaDials.Release();
                    }
                    if (slot.Attached && _configuration.ReconnectionSettings.WaitAfterReconnect > TimeSpan.Zero)
                    {
                        await Task.Delay(_configuration.ReconnectionSettings.WaitAfterReconnect, token);
                    }
                    lock (_pollRoutingGate)
                    {
                        if (_consensusSession.LinkGeneration(slot.Generation) is null || token.IsCancellationRequested || _disposed)
                        {
                            connection.Dispose();
                            return;
                        }
                        slot.Connection = connection;
                        slot.Attached = true;
                        slot.DialFailed = false;
                        slot.ConsecutiveHeartbeatMisses = 0;
                        attempts = 0;
                        if (_metadataReplica == slot.ReplicaId && _connection is { } bootstrap
                            && !_replicaLinks.Values.Any(candidate => ReferenceEquals(candidate.Connection, bootstrap)))
                        {
                            _connection = null;
                            bootstrap.Dispose();
                        }
                        NotifyReplicaChange();
                    }
                    connection = null;
                }
                catch (Exception error) when (!token.IsCancellationRequested && !_disposed
                    && error is not VsrSessionEvictedException
                    && (VsrConnection.IsConnectionException(error) || error is AuthenticationException or IggyInvalidStatusCodeException
                    { StatusCode: VsrError.TRANSIENT_NOT_COMMITTED or VsrError.TRANSIENT_NOT_ACCEPTED or VsrError.NOT_PRIMARY }
                    or IggyInvalidStatusCodeException { FromServer: false, StatusCode: VsrError.INVALID_FORMAT }))
                {
                    connection?.Dispose();
                    lock (_pollRoutingGate)
                    {
                        slot.DialFailed = connection is null;
                        NotifyReplicaChange();
                    }
                }
                catch (Exception error)
                {
                    connection?.Dispose();
                    // The bind is what decides, so a StaleClient refusal of the bind ends the session.
                    if (IsSessionFailure(error, binding: true)
                        || error is IggyInvalidStatusCodeException { FromServer: true, StatusCode: VsrError.STALE_CLIENT })
                    {
                        ScheduleSessionRecovery(slot.Generation);
                    }
                    lock (_pollRoutingGate)
                    {
                        slot.Failure = CallerError(error);
                    }
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        finally
        {
            lock (_pollRoutingGate)
            {
                slot.Connection?.Dispose();
                slot.Connection = null;
                // Marked only here, so a restart cannot start before this cleanup and lose its new connection.
                if (exhausted)
                {
                    slot.Failure = _configuration.ReconnectionSettings.Enabled
                        ? new IOException("Replica reconnection attempts exhausted.") : new NotConnectedException();
                    slot.RetriesExhausted = true;
                }
                NotifyReplicaChange();
            }
        }
    }

    private TimeSpan ReconnectDelay(int attempts)
    {
        var settings = _configuration.ReconnectionSettings;
        var initial = Math.Max(1, settings.InitialDelay.TotalMilliseconds);
        var maximum = Math.Min(MaxReconnectBackoffMs, Math.Max(initial, settings.MaxDelay.TotalMilliseconds));
        var multiplier = settings.UseExponentialBackoff ? Math.Max(1, settings.BackoffMultiplier) : 1;
        var upper = Math.Min(maximum, initial * Math.Pow(multiplier, Math.Min(attempts, 16)));
        return TimeSpan.FromMilliseconds(Random.Shared.NextDouble() * upper);
    }

    private async Task<VsrConnection> DialReplicaAsync(string endpoint, CancellationToken token)
    {
        if (!ServerAddress.TryParse(endpoint, out var host, out var port))
        {
            throw new InvalidBaseAddressException();
        }
        var generation = _consensusSession.Generation;
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(token, _clientLifetime.Token);
        cancellation.CancelAfter(FailoverDialTimeout);
        Socket? socket = new(ServerAddress.AddressFamilyOf(host), SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        try
        {
            if (_configuration.SendBufferSize is { } sendBufferSize)
            {
                socket.SendBufferSize = sendBufferSize;
            }
            if (_configuration.ReceiveBufferSize is { } receiveBufferSize)
            {
                socket.ReceiveBufferSize = receiveBufferSize;
            }
            await socket.ConnectAsync(host, port, cancellation.Token);
            var stream = _configuration.TlsSettings.Enabled
                ? await CreateSslStreamAndAuthenticate(socket, _configuration.TlsSettings, cancellation.Token)
                : new NetworkStream(socket, true);
            socket = null;
            return new VsrConnection(stream, _consensusSession, _configuration.MaxResponseFrameSize,
                VsrRequestTimeoutMs, connection => NotifyReplicaDrop(connection, generation), _logger, commit => ObserveMetadataCommit(commit, generation));
        }
        catch (OperationCanceledException error) when (!token.IsCancellationRequested && !_disposed)
        {
            throw new IOException("Replica connection establishment timed out.", error);
        }
        finally
        {
            socket?.Dispose();
        }
    }

    private async Task<VsrConnection?> FindReadyReplicaAsync(byte replica, CancellationToken token)
    {
        while (true)
        {
            Task changed;
            lock (_pollRoutingGate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (!_replicaLinks.TryGetValue(replica, out var slot))
                {
                    return null;
                }
                if (slot.Connection is { IsReady: true } ready)
                {
                    return ready;
                }
                if (slot.Failure is { } failure)
                {
                    if (!IsFinalLinkFailure(failure))
                    {
                        return null;
                    }
                    throw failure;
                }
                if (slot.Attached || slot.DialFailed)
                {
                    return null;
                }
                changed = _replicaChanged.Task;
            }
            await changed.WaitAsync(token);
        }
    }

    /// <summary>
    ///     The ready replica links. When none is ready and every link has a final failure, it throws one of those
    ///     failures, because no wait can bring a link back. With reconnection off and no link left, as after a
    ///     session failure, it throws NotConnectedException for the same reason.
    /// </summary>
    private VsrConnection[] ReadyReplicaLinksOrThrow(bool failFastWhenNoLinks = false)
    {
        lock (_pollRoutingGate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var links = ReadyReplicaLinks();
            if (links.Length == 0 && _replicaLinks.Count == 0
                && (failFastWhenNoLinks || !_configuration.ReconnectionSettings.Enabled
                    || (!RecoveryActive && _activeConnects == 0)))
            {
                throw _consensusSession.StopCause ?? new NotConnectedException();
            }
            if (links.Length == 0 && _replicaLinks.Values.FirstOrDefault()?.Failure is { } failure
                && _replicaLinks.Values.All(slot => slot.Failure is { } other && IsFinalLinkFailure(other)))
            {
                throw failure;
            }
            return links;
        }
    }

    /// <summary>
    ///     Whether a link failure is final. A lost connection is not while reconnection is on, because the link
    ///     reconnects or the heartbeat restarts it.
    /// </summary>
    private bool IsFinalLinkFailure(Exception failure) =>
        !VsrConnection.IsConnectionException(failure) || !_configuration.ReconnectionSettings.Enabled;

    private VsrConnection[] ReadyReplicaLinks()
    {
        lock (_pollRoutingGate)
        {
            var ready = _replicaLinks.Values.Select(slot => slot.Connection).OfType<VsrConnection>()
                .Where(connection => connection.IsReady).ToList();
            if (_connection is { IsReady: true } bootstrap
                && (!_consensusSession.IsBound || bootstrap.SessionBound)
                && !ready.Contains(bootstrap))
            {
                ready.Add(bootstrap);
            }
            return ready.ToArray();
        }
    }

    /// <summary>
    ///     Restarts each link that used up its reconnection retries, with a fresh budget. A request never dials,
    ///     so without this the budget would limit the life of the client instead of one reconnect burst. Logout
    ///     ends the session and Dispose marks the client disposed before either stops the links, so a restart
    ///     never undoes them.
    /// </summary>
    private void RestartExhaustedReplicaLinks()
    {
        lock (_pollRoutingGate)
        {
            if (_disposed || !_consensusSession.IsBound || !_configuration.ReconnectionSettings.Enabled)
            {
                return;
            }
            foreach (var slot in _replicaLinks.Values.Where(slot => slot.RetriesExhausted
                && _consensusSession.LinkGeneration(slot.Generation) is not null))
            {
                slot.RetriesExhausted = false;
                slot.Failure = null;
                _ = Task.Run(() => RunReplicaLinkAsync(slot));
            }
        }
    }

    private void PingReadyReplicas()
    {
        lock (_pollRoutingGate)
        {
            foreach (var slot in _replicaLinks.Values)
            {
                if (slot.Connection is { IsReady: true } connection && slot.Heartbeat is null or { IsCompleted: true })
                {
                    slot.Heartbeat = PingReplicaAsync(slot, connection, slot.Lifetime.Token);
                }
            }
        }
    }

    private async Task PingReplicaAsync(ReplicaSlot slot, VsrConnection connection, CancellationToken token)
    {
        var bytesBefore = connection.ReplyBytesRead;
        var deadline = Environment.TickCount64 + (long)Math.Min(VsrRequestTimeoutMs,
            _configuration.HeartbeatInterval.TotalMilliseconds);
        var attempt = await connection.SendAttemptAsync(CommandCodes.PING_CODE, ReadOnlyMemory<byte>.Empty,
            deadline, deadline, false, token, retryTransient: false);
        attempt.Response?.Dispose();
        if (attempt.Error is null || connection.ReplyBytesRead != bytesBefore)
        {
            Volatile.Write(ref slot.ConsecutiveHeartbeatMisses, 0);
            return;
        }
        if (!token.IsCancellationRequested)
        {
            _logger.LogWarning(attempt.Error, "Replica heartbeat failed");
            if (attempt.RequestStarted
                && attempt.Error is not IggyInvalidStatusCodeException { FromServer: true })
            {
                var misses = Interlocked.Increment(ref slot.ConsecutiveHeartbeatMisses);
                if (misses >= 2 && connection.TryFailIfIdle(bytesBefore,
                        new IOException("Replica link stopped answering heartbeats.", attempt.Error)))
                {
                    Volatile.Write(ref slot.ConsecutiveHeartbeatMisses, 0);
                }
            }
        }
    }

    private void StopReplicaLinks()
    {
        ReplicaSlot[] stopped;
        lock (_pollRoutingGate)
        {
            stopped = [.. _replicaLinks.Values];
            _replicaLinks.Clear();
            NotifyReplicaChange();
        }
        foreach (var slot in stopped)
        {
            slot.Lifetime.Cancel();
            slot.Connection?.Dispose();
        }
    }

    private void NotifyReplicaDrop(VsrConnection connection, ulong dialedUnder)
    {
        lock (_pollRoutingGate)
        {
            if (IsSessionFailure(connection.Failure) && _consensusSession.LinkGeneration(dialedUnder) is { } generation)
            {
                ScheduleSessionRecovery(generation);
            }
            NotifyReplicaChange();
        }
    }

    private void NotifyReplicaChange()
    {
        var changed = _replicaChanged;
        _replicaChanged = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        changed.TrySetResult();
        if (_disposed || !_consensusSession.IsBound)
        {
            return;
        }
        if (ReadyReplicaLinks().Length > 0)
        {
            if (!_signInWithdrawn
                && !(RecoveryActive && (!_configuration.ReconnectionSettings.Enabled || SignInSettings() is null)))
            {
                SetConnectionState(ConnectionState.Authenticated);
            }
        }
        else
        {
            SetConnectionState(ConnectionState.Disconnected);
        }
    }

    /// <summary>
    ///     Whether a verdict ends the session. A StaleClient refusal before commit does not: it fails only the link
    ///     that carried it, and the bind on a new link decides. A committed StaleClient result comes from the
    ///     replicated session epoch, so it does.
    /// </summary>
    private static bool IsSessionFailure(Exception? error, bool binding = false) =>
        (error is VsrSessionEvictedException && (binding || !VsrConnection.IsDetachedSession(error)))
        || error is IggyInvalidStatusCodeException
        {
            FromServer: true,
            StatusCode: VsrError.UNAUTHENTICATED or VsrError.SESSION_MISMATCH
        }
        or IggyInvalidStatusCodeException { FromServer: true, Committed: true, StatusCode: VsrError.STALE_CLIENT };

    /// <summary>
    ///     Whether a failure can clear on another link or in a later attempt: a lost link, a refusal during a view
    ///     change or a primary move, or a link that the server detached. The Rust sweep goes on after the same set. A
    ///     recovery resumes the session it kept only after these, because a retry repeats any other failure, such as
    ///     a malformed roster.
    /// </summary>
    private static bool IsTransientFailure(Exception error) => VsrConnection.IsConnectionException(error)
        || error is IggyInvalidStatusCodeException
        {
            StatusCode: VsrError.TRANSIENT_NOT_COMMITTED or VsrError.TRANSIENT_NOT_ACCEPTED or VsrError.NOT_PRIMARY
                or VsrError.STALE_CLIENT
        };

    /// <summary>
    ///     The error a caller sees for a failed attempt. The eviction type is internal, so an eviction surfaces as
    ///     the verdict it carries. Apply it only where the error leaves for a caller: the session failure and
    ///     unknown outcome checks need the eviction itself.
    /// </summary>
    private static Exception CallerError(Exception error) =>
        error is VsrSessionEvictedException evicted ? evicted.Verdict : error;

    private void ScheduleSessionRecovery(ulong generation)
    {
        lock (_pollRoutingGate)
        {
            if (_disposed || !_consensusSession.IsBound || generation != _consensusSession.Generation)
            {
                return;
            }
            if (!_configuration.ReconnectionSettings.Enabled || SignInSettings() is null)
            {
                // Report Disconnected synchronously under the current session generation before the async reset
                // re-arms the session and fails calls.
                SetConnectionState(ConnectionState.Disconnected);
            }
            if (RecoveryActive)
            {
                if (_pendingRecoveryGeneration is null || generation > _pendingRecoveryGeneration.Value)
                {
                    _pendingRecoveryGeneration = generation;
                }
                return;
            }
            _pendingRecoveryGeneration = generation;
            var cancellation = CancellationTokenSource.CreateLinkedTokenSource(_clientLifetime.Token);
            _sessionRecoveryCancellation = cancellation;
            Volatile.Write(ref _sessionRecovery, Task.Run(() => RecoverSessionLoopAsync(cancellation)));
        }
    }

    /// <summary>
    ///     The running session recovery when it signs in again. A call that cannot have been applied yet waits for it,
    ///     and starts over under the new session instead of failing with the old one.
    ///     Admission holds the lane lock, so this read must not take the routing lock. Recovery checks credentials.
    /// </summary>
    private Task? SignInRecovery() =>
        _configuration.ReconnectionSettings.Enabled
        && Volatile.Read(ref _sessionRecovery) is { IsCompleted: false } recovery ? recovery : null;

    /// <summary>
    ///     Whether a call of <paramref name="generation" /> that cannot have been applied yet goes on under another
    ///     session: a recovery signs one in, or one that continues the call's own is bound.
    /// </summary>
    private bool ResumesUnderNewSession(ulong generation) => SignInRecovery() is not null
        || _consensusSession.Successor(generation) is { } successor && successor != generation;

    private async Task RecoverSessionLoopAsync(CancellationTokenSource cancellation)
    {
        var token = cancellation.Token;
        var round = 0;
        try
        {
            while (true)
            {
                ulong generation;
                lock (_pollRoutingGate)
                {
                    if (_disposed || token.IsCancellationRequested || _pendingRecoveryGeneration is not { } pending)
                    {
                        FinishRecoveryLocked(cancellation);
                        return;
                    }
                    _pendingRecoveryGeneration = null;
                    generation = pending;
                }

                if (round++ > 0)
                {
                    await Task.Delay(ReconnectDelay(0), token);
                }

                await RecoverSessionAsync(generation, token);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        finally
        {
            lock (_pollRoutingGate)
            {
                FinishRecoveryLocked(cancellation);
            }
            cancellation.Dispose();
        }
    }

    private void FinishRecoveryLocked(CancellationTokenSource cancellation)
    {
        if (ReferenceEquals(_sessionRecoveryCancellation, cancellation))
        {
            _sessionRecoveryCancellation = null;
            _pendingRecoveryGeneration = null;
            NotifyReplicaChange();
        }
    }

    private async Task RecoverSessionAsync(ulong generation, CancellationToken token)
    {
        try
        {
            var attempts = 0;
            while (!token.IsCancellationRequested)
            {
                var acquired = false;
                var recoveryOwner = new SignInOwner(generation);
                Exception failure;
                try
                {
                    await _connectGate.WaitAsync(token);
                    acquired = true;
                    AutoLoginSettings? settings;
                    bool resumes;
                    lock (_pollRoutingGate)
                    {
                        if (_disposed || token.IsCancellationRequested)
                        {
                            return;
                        }
                        if (attempts == 0)
                        {
                            if (generation != _consensusSession.Generation)
                            {
                                return;
                            }
                            if (!_configuration.ReconnectionSettings.Enabled || SignInSettings() is null)
                            {
                                ResetConsensusSession(ConnectionState.Disconnected, stops: true);
                                return;
                            }
                        }
                        else
                        {
                            if (_consensusSession.Ended(generation) is not null)
                            {
                                return;
                            }
                            if (_consensusSession.IsBound && ReadyReplicaLinks().Length > 0)
                            {
                                return;
                            }
                            if (!_configuration.ReconnectionSettings.Enabled || SignInSettings() is null)
                            {
                                return;
                            }
                        }
                        settings = SignInSettings();
                        if (settings is null)
                        {
                            return;
                        }
                        // The first attempt finds the session that failed. A later one finds a session bound only when
                        // an earlier attempt kept it.
                        resumes = attempts > 0 && _consensusSession.IsBound;
                        EnsureSignInOwner(generation);
                        if (!resumes)
                        {
                            ResetConsensusSession(ConnectionState.Disconnected, continues: true);
                        }
                    }

                    await TryEstablishConnectionAsync(resumes, token, recoveryOwner, continues: true);
                    if (resumes)
                    {
                        StartHeartbeat();
                    }
                    else
                    {
                        await AutoLoginAsync(settings, token, recoveryOwner, continues: true);
                    }
                    if (BeforeRecoveryExitHook is { } hook)
                    {
                        await hook();
                    }
                    return;
                }
                catch (Exception error) when (IsConnectionConfigurationFault(error))
                {
                    await ResetConsensusSessionAsync(error, stops: true, owner: generation);
                    failure = error;
                }
                catch (Exception error) when (!token.IsCancellationRequested
                    && _consensusSession.Ended(generation) is null
                    && (!_consensusSession.IsBound || IsTransientFailure(error)))
                {
                    failure = error;
                }
                finally
                {
                    if (acquired)
                    {
                        _connectGate.Release();
                    }
                }

                if (IsConnectionConfigurationFault(failure))
                {
                    _logger.LogWarning(failure, "Consensus session recovery stopped due to configuration error");
                    return;
                }

                _logger.LogWarning(failure, "Consensus session recovery will retry before a sign-in decision");
                var delay = recoveryOwner.DialRetriesExhausted
                    ? _configuration.HeartbeatInterval
                    : ReconnectDelay(attempts);
                attempts++;
                await Task.Delay(delay, token);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (Exception error)
        {
            _logger.LogWarning(error, "Consensus session recovery failed");
        }
    }

    private void CancelSessionRecovery()
    {
        CancellationTokenSource? cancellation;
        lock (_pollRoutingGate)
        {
            cancellation = _sessionRecoveryCancellation;
        }
        cancellation?.Cancel();
    }
}
