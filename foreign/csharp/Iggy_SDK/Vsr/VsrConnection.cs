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
using System.Net.Sockets;
using System.Numerics;
using System.Threading.Channels;
using Apache.Iggy.Contracts;
using Apache.Iggy.Exceptions;
using Apache.Iggy.Utils;
using Microsoft.Extensions.Logging;

namespace Apache.Iggy.Vsr;

/// <summary>
///     A bounded multiplexed connection. The writer owns frame boundaries. The reader correlates replies
///     by request id. Canceling one exchange never interrupts either task or another request. A canceled deferred
///     request that already went out is also canceled on the server, with a header-only frame that the server
///     never answers.
/// </summary>
internal sealed class VsrConnection : IDisposable
{
    internal const int WRITE_QUEUE_CAPACITY = 32;
    internal const int MAX_PENDING_REQUESTS = 256;
    private const int TransientRetryIntervalMs = 50;

    private sealed class PendingRequest(ReadOnlyMemory<byte> frame, int code, long deadline, bool clearSensitiveReply,
        SharedRequestFrame? owner, byte[]? pooledBuffer = null, bool clearPooledOnReturn = false)
    {
        internal readonly ReadOnlyMemory<byte> Frame = frame;
        internal readonly int Code = code;
        internal readonly long Deadline = deadline;
        internal readonly bool ClearSensitiveReply = clearSensitiveReply;
        internal readonly SharedRequestFrame? Owner = owner;
        internal readonly byte[]? PooledBuffer = pooledBuffer;
        internal readonly bool ClearPooledOnReturn = clearPooledOnReturn;
        internal readonly TaskCompletionSource<VsrAttempt> Completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal readonly ulong RequestId = BinaryPrimitives.ReadUInt64LittleEndian(frame.Span[VsrHeader.REQUEST_ID_OFFSET..]);
        internal readonly UInt128 ClientId = BinaryPrimitives.ReadUInt128LittleEndian(frame.Span[VsrHeader.REQUEST_CLIENT_OFFSET..]);
        internal readonly UInt128 RequestChecksum = BinaryPrimitives.ReadUInt128LittleEndian(frame.Span[VsrHeader.REQUEST_CHECKSUM_OFFSET..]);
        internal readonly ulong Incarnation = BinaryPrimitives.ReadUInt64LittleEndian(frame.Span[VsrHeader.REQUEST_INCARNATION_OFFSET..]);
        internal readonly ulong Session = BinaryPrimitives.ReadUInt64LittleEndian(frame.Span[VsrHeader.REQUEST_SESSION_OFFSET..]);
        internal bool Started;
        internal bool CancelSent;
        private int _bufferReleased;

        internal void ReleaseFrame()
        {
            if (Interlocked.Exchange(ref _bufferReleased, 1) != 0)
            {
                return;
            }
            if (Owner is not null)
            {
                Owner.Release();
            }
            else if (PooledBuffer is not null)
            {
                if (ClearPooledOnReturn)
                {
                    Array.Clear(PooledBuffer, 0, Frame.Length);
                }
                ArrayPool<byte>.Shared.Return(PooledBuffer);
            }
        }
    }

    private readonly object _gate = new();
    private readonly Dictionary<ulong, PendingRequest> _pending = [];
    private readonly SemaphoreSlim _pendingCapacity = new(MAX_PENDING_REQUESTS, MAX_PENDING_REQUESTS);

    /// <summary>
    ///     Bounds the queued request frames instead of the channel: a cancel is queued from a cancellation callback,
    ///     which cannot wait for room.
    /// </summary>
    private readonly SemaphoreSlim _writeSlots = new(WRITE_QUEUE_CAPACITY, WRITE_QUEUE_CAPACITY);
    private readonly Channel<PendingRequest> _writes = Channel.CreateUnbounded<PendingRequest>(
        new UnboundedChannelOptions { SingleReader = true });
    private readonly CancellationTokenSource _lifetime = new();
    private readonly Stream _stream;
    private readonly ConsensusSession _session;
    private readonly long _maxResponseFrameSize;
    private readonly int _requestTimeoutMs;
    private readonly Action<VsrConnection> _onDropped;
    private readonly Action<ulong>? _observeMetadataCommit;
    private readonly ILogger _logger;
    private readonly TaskCompletionSource _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private bool _started;
    private long _replySilenceDeadline;
    private bool _waitingForActiveDeadlines;
    private Exception? _failure;
    private long _replyBytesRead;
    private bool _sessionBound;

    private volatile uint _declaredProtocol = LoginRegister.PROTOCOL_VERSION_MIN;
    internal uint Protocol { get; set; } = LoginRegister.PROTOCOL_VERSION_MIN;

    internal Task Closed => _closed.Task;
    internal bool IsReady => Failure is null && !_closed.Task.IsCompleted;
    internal Exception? Failure => Volatile.Read(ref _failure);
    internal long ReplyBytesRead => Volatile.Read(ref _replyBytesRead);

    internal bool HasNonPingPending
    {
        get
        {
            lock (_gate)
            {
                return _pending.Values.Any(request => request.Code != CommandCodes.PING_CODE);
            }
        }
    }

    internal bool SessionBound
    {
        get => Volatile.Read(ref _sessionBound);
        set => Volatile.Write(ref _sessionBound, value);
    }

    internal bool TryFailIfIdle(long expectedReplyBytesRead, Exception error)
    {
        lock (_gate)
        {
            if (_failure is not null || Interlocked.Read(ref _replyBytesRead) != expectedReplyBytesRead)
            {
                return false;
            }
            foreach (var request in _pending.Values)
            {
                if (request.Code != CommandCodes.PING_CODE)
                {
                    return false;
                }
            }
            _failure = error;
            _writes.Writer.TryComplete(error);
            foreach (var request in _pending.Values)
            {
                request.Completion.TrySetResult(VsrAttempt.Failed(true, error, request.Started));
            }
            _pending.Clear();
        }
        _lifetime.Cancel();
        _stream.Dispose();
        _closed.TrySetResult();
        _onDropped(this);
        return true;
    }

    internal VsrConnection(Stream stream, ConsensusSession session, long maxResponseFrameSize, int requestTimeoutMs,
        Action<VsrConnection> onDropped, ILogger logger, Action<ulong>? observeMetadataCommit = null)
    {
        _stream = stream;
        _session = session;
        _maxResponseFrameSize = maxResponseFrameSize;
        _requestTimeoutMs = requestTimeoutMs;
        _onDropped = onDropped;
        _logger = logger;
        _observeMetadataCommit = observeMetadataCommit;
    }

    public void Dispose() => Fail(new ObjectDisposedException(nameof(VsrConnection)), notify: false);

    internal static bool IsConnectionException(Exception error) => error is IggyZeroBytesException
        or NotConnectedException or SocketException or IOException or ObjectDisposedException
        || IsDetachedSession(error);

    internal static bool IsDetachedSession(Exception? error) => error is VsrSessionEvictedException
    {
        Reason: EvictionReason.NoSession or EvictionReason.StaleClient
    };

    /// <summary>
    ///     Sends a retained frame. <paramref name="serverCancellation" /> ends the request while it has not gone out.
    ///     After that it only asks the server to cancel it and the request keeps its reply slot, because a read that
    ///     commits answers once either way: refused when the cancel won, or with what it stored.
    /// </summary>
    internal Task<VsrAttempt> SendFrameAsync(ClientOperation operation, long deadline, bool clearSensitiveReply,
        CancellationToken token, CancellationToken serverCancellation = default) =>
        ExchangeAsync(operation.Code, operation.Body, operation.Identity, operation.Context, deadline, clearSensitiveReply, token,
            operation.Frame, serverCancellation);

    internal async ValueTask<VsrAttempt> SendAttemptAsync(int code, ReadOnlyMemory<byte> body,
        long transientDeadline, long readDeadline, bool clearSensitiveReply, CancellationToken token,
        bool retryTransient = true, PartitionContext context = default, SessionFrame? retainedFrame = null)
    {
        SessionFrame frame;
        try
        {
            frame = retainedFrame ?? _session.Resolve(VsrOperations.ForCode(code));
        }
        catch (Exception error)
        {
            return VsrAttempt.Failed(false, error, false);
        }

        var uncertain = false;
        while (true)
        {
            var attempt = await ExchangeAsync(code, body, frame, context, readDeadline, clearSensitiveReply, token);
            if (attempt.Error is not IggyInvalidStatusCodeException error)
            {
                return attempt;
            }
            uncertain |= error is { FromServer: true, StatusCode: VsrError.TRANSIENT_NOT_COMMITTED };
            var masked = uncertain && error.FromServer && !error.Committed
                && error.StatusCode != VsrError.TRANSIENT_NOT_COMMITTED;
            var verdict = masked
                ? VsrError.FromServer(VsrError.TRANSIENT_NOT_COMMITTED,
                    "A later refusal does not resolve the original request outcome.")
                : error;
            verdict.CommandCode = code;
            var deadline = verdict.StatusCode == VsrError.TRANSIENT_NOT_COMMITTED
                ? readDeadline : transientDeadline;
            if (!retryTransient || !verdict.FromServer || verdict.Committed
                || (masked && error.StatusCode is VsrError.REQUEST_TOO_OLD or VsrError.INVALID_COMMAND)
                || verdict.StatusCode is not (VsrError.TRANSIENT_NOT_COMMITTED or VsrError.TRANSIENT_NOT_ACCEPTED)
                || Environment.TickCount64 >= deadline)
            {
                return attempt with { Error = verdict };
            }
            try
            {
                await Task.Delay((int)Math.Clamp(deadline - Environment.TickCount64, 0, TransientRetryIntervalMs), token);
                if (Environment.TickCount64 + TransientRetryIntervalMs >= readDeadline)
                {
                    return attempt with { Error = verdict };
                }
            }
            catch (OperationCanceledException cancellation)
            {
                return VsrAttempt.Failed(true, cancellation, attempt.RequestStarted);
            }
        }
    }

    private async Task<VsrAttempt> ExchangeAsync(int code, ReadOnlyMemory<byte> body, SessionFrame frame,
        PartitionContext context, long deadline, bool clearSensitiveReply, CancellationToken token,
        SharedRequestFrame? owner = null, CancellationToken serverCancellation = default)
    {
        var remainingMs = (int)Math.Clamp(deadline - Environment.TickCount64, 0, int.MaxValue);
        var usePooledCts = !token.CanBeCanceled && !serverCancellation.CanBeCanceled;
        var cancellation = usePooledCts
            ? CancellationSourcePool.Rent(remainingMs)
            : CancellationTokenSource.CreateLinkedTokenSource(token, _lifetime.Token);
        CancellationTokenRegistration lifetimeReg = default;
        if (usePooledCts)
        {
            lifetimeReg = _lifetime.Token.UnsafeRegister(
                static state => ((CancellationTokenSource)state!).Cancel(), cancellation);
        }
        else
        {
            cancellation.CancelAfter(remainingMs);
        }
        using var unsent = serverCancellation.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellation.Token, serverCancellation)
            : null;
        var sendToken = unsent?.Token ?? cancellation.Token;
        var admitted = false;
        PendingRequest? request = null;
        var handedToWriter = false;
        try
        {
            if (!_pendingCapacity.Wait(0))
            {
                await _pendingCapacity.WaitAsync(sendToken);
            }
            admitted = true;
            ReadOnlyMemory<byte> encoded;
            byte[]? pooledBuffer = null;
            var clearPooled = false;
            if (owner is not null)
            {
                encoded = owner.FrameMemory;
            }
            else
            {
                var totalSize = checked(VsrHeader.HEADER_SIZE + body.Length);
                pooledBuffer = ArrayPool<byte>.Shared.Rent(totalSize);
                clearPooled = MutationLanes.HasSensitiveRequest(code);
                try
                {
                    VsrHeader.EncodeRequestHeader(pooledBuffer, _session, code, body.Span, context, frame);
                    body.CopyTo(pooledBuffer.AsMemory(VsrHeader.HEADER_SIZE));
                }
                catch
                {
                    if (clearPooled)
                    {
                        Array.Clear(pooledBuffer, 0, totalSize);
                    }
                    ArrayPool<byte>.Shared.Return(pooledBuffer);
                    throw;
                }
                encoded = pooledBuffer.AsMemory(0, totalSize);
            }
            request = new PendingRequest(encoded, code, deadline, clearSensitiveReply, owner, pooledBuffer, clearPooled);
            lock (_gate)
            {
                if (_failure is { } failure)
                {
                    return VsrAttempt.Failed(true, failure, false);
                }
                if (!_pending.TryAdd(frame.RequestId, request))
                {
                    return VsrAttempt.Failed(true, VsrError.Exception(VsrError.INVALID_COMMAND,
                        "The request id already has an active exchange."), false);
                }
                if (!_started)
                {
                    _started = true;
                    _ = Task.Run(ReadRepliesAsync);
                    _ = Task.Run(WriteFramesAsync);
                }
            }
            using var registration = cancellation.Token.UnsafeRegister(
                static state =>
                {
                    var (conn, req, callerToken) = ((VsrConnection, PendingRequest, CancellationToken))state!;
                    conn.Cancel(req, callerToken);
                },
                (this, request, token));
            using var serverRegistration = serverCancellation.CanBeCanceled
                ? serverCancellation.Register(() => CancelOnServer(request, serverCancellation))
                : default;
            try
            {
                if (!_writeSlots.Wait(0))
                {
                    await _writeSlots.WaitAsync(sendToken);
                }
                lock (_gate)
                {
                    // Fail completes every pending request under this lock before it completes the channel, so an
                    // open request always finds the channel open.
                    if (request.Completion.Task.IsCompleted)
                    {
                        _writeSlots.Release();
                    }
                    else
                    {
                        owner?.Acquire();
                        request.Started = true;
                        handedToWriter = true;
                        _writes.Writer.TryWrite(request);
                        if (_replySilenceDeadline == 0)
                        {
                            _replySilenceDeadline = Environment.TickCount64 + _requestTimeoutMs;
                        }
                    }
                }
            }
            catch (OperationCanceledException)
            {
                if (serverCancellation.IsCancellationRequested)
                {
                    CancelOnServer(request, serverCancellation);
                }
                else
                {
                    Cancel(request, token);
                }
            }
            return await request.Completion.Task;
        }
        catch (Exception error)
        {
            if (request is not null)
            {
                lock (_gate)
                {
                    if (_pending.TryGetValue(request.RequestId, out var active) && ReferenceEquals(active, request))
                    {
                        _pending.Remove(request.RequestId);
                    }
                }
            }
            if (error is OperationCanceledException && !token.IsCancellationRequested
                && !serverCancellation.IsCancellationRequested)
            {
                error = _failure ?? new IOException($"Timed out after {_requestTimeoutMs} ms waiting for a consensus reply.");
            }
            return VsrAttempt.Failed(request is not null, error, request?.Started ?? false);
        }
        finally
        {
            if (request is not null && !handedToWriter && owner is null)
            {
                request.ReleaseFrame();
            }
            lifetimeReg.Dispose();
            if (usePooledCts)
            {
                CancellationSourcePool.Return(cancellation);
            }
            else
            {
                cancellation.Dispose();
            }
            if (admitted)
            {
                _pendingCapacity.Release();
            }
        }
    }

    private void Cancel(PendingRequest request, CancellationToken token)
    {
        lock (_gate)
        {
            if (_pending.TryGetValue(request.RequestId, out var active) && ReferenceEquals(active, request))
            {
                _pending.Remove(request.RequestId);
            }
            var error = token.IsCancellationRequested ? new OperationCanceledException(token)
                : _failure ?? new IOException($"Timed out after {_requestTimeoutMs} ms waiting for a consensus reply.");
            if (request.Completion.TrySetResult(VsrAttempt.Failed(true, error, request.Started)) && request.Started
                && IsDeferred(request.Code) && !request.CancelSent)
            {
                // A parked request would hold its server slot until its wait ends. A frame the writer skips gets
                // the cancel too, and the server ignores a cancel for a request it does not hold.
                _writes.Writer.TryWrite(DeferredCancellation(request));
                // The server answers neither the cancel nor the canceled request, so the silence watchdog must not
                // wait for a reply that never comes. An expired deadline keeps it: a missing reply is the symptom.
                if (token.IsCancellationRequested && _pending.Count == 0)
                {
                    _replySilenceDeadline = 0;
                    _waitingForActiveDeadlines = false;
                }
            }
        }
    }

    private void CancelOnServer(PendingRequest request, CancellationToken serverCancellation)
    {
        lock (_gate)
        {
            if (request.Completion.Task.IsCompleted || request.CancelSent)
            {
                return;
            }
            if (!request.Started)
            {
                if (_pending.TryGetValue(request.RequestId, out var active) && ReferenceEquals(active, request))
                {
                    _pending.Remove(request.RequestId);
                }
                request.Completion.TrySetResult(VsrAttempt.Failed(true,
                    new OperationCanceledException(serverCancellation), false));
                return;
            }
            if (IsDeferred(request.Code))
            {
                request.CancelSent = true;
                _writes.Writer.TryWrite(DeferredCancellation(request));
            }
        }
    }

    private static bool IsDeferred(int code) =>
        code is CommandCodes.POLL_MESSAGES_DEFERRED_CODE or CommandCodes.FETCH_MESSAGES_CODE
            or CommandCodes.FETCH_MESSAGES_FROM_REPLICA_CODE;

    private PendingRequest DeferredCancellation(PendingRequest request)
    {
        var frame = ArrayPool<byte>.Shared.Rent(VsrHeader.HEADER_SIZE);
        VsrHeader.EncodeRequestHeader(frame, _session, CommandCodes.CANCEL_DEFERRED_REQUEST_CODE,
            ReadOnlySpan<byte>.Empty, retainedFrame: new SessionFrame(request.ClientId, request.RequestId, request.Session));
        return new PendingRequest(frame.AsMemory(0, VsrHeader.HEADER_SIZE), CommandCodes.CANCEL_DEFERRED_REQUEST_CODE,
            request.Deadline, false, null, frame, clearPooledOnReturn: false);
    }

    private async Task WriteFramesAsync()
    {
        var writeCts = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token);
        var needsFlush = _stream is not NetworkStream;
        try
        {
            await foreach (var request in _writes.Reader.ReadAllAsync(_lifetime.Token))
            {
                try
                {
                    // A cancel took no slot. Its completion never ends, so it is always written.
                    if (request.Code != CommandCodes.CANCEL_DEFERRED_REQUEST_CODE)
                    {
                        _writeSlots.Release();
                    }
                    if (!request.Completion.Task.IsCompleted)
                    {
                        writeCts.CancelAfter(_requestTimeoutMs);
                        if (request.Code is CommandCodes.LOGIN_REGISTER_CODE or CommandCodes.LOGIN_REGISTER_WITH_PAT_CODE
                            or CommandCodes.BIND_SESSION_CODE && request.Frame.Length >= VsrHeader.HEADER_SIZE + sizeof(uint))
                        {
                            _declaredProtocol = BinaryPrimitives.ReadUInt32LittleEndian(request.Frame.Span[VsrHeader.HEADER_SIZE..]);
                        }
                        await _stream.WriteAsync(request.Frame, writeCts.Token);
                        if (needsFlush)
                        {
                            await _stream.FlushAsync(writeCts.Token);
                        }
                        if (!writeCts.TryReset())
                        {
                            writeCts.Dispose();
                            writeCts = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token);
                        }
                    }
                }
                finally
                {
                    request.ReleaseFrame();
                }
            }
        }
        catch (Exception error)
        {
            Fail(error);
        }
        finally
        {
            writeCts.Dispose();
            while (_writes.Reader.TryRead(out var queued))
            {
                queued.ReleaseFrame();
            }
        }
    }

    private const int InitialReadBufferSize = 64 * 1024;
    private const int MaxReadBufferSize = 2 * 1024 * 1024;
    private const int ZeroCopyHandoffThreshold = 8 * 1024;

    private async Task ReadRepliesAsync()
    {
        var header = new byte[VsrHeader.HEADER_SIZE];
        byte[]? readBuf = ArrayPool<byte>.Shared.Rent(InitialReadBufferSize);
        var readPos = 0;
        var readEnd = 0;
        var readCap = InitialReadBufferSize;
        var frameCts = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token);
        try
        {
            while (true)
            {
                if (readPos == readEnd)
                {
                    if (readBuf is null)
                    {
                        readBuf = ArrayPool<byte>.Shared.Rent(readCap);
                    }
                    else if (readBuf.Length < readCap)
                    {
                        ArrayPool<byte>.Shared.Return(readBuf);
                        readBuf = ArrayPool<byte>.Shared.Rent(readCap);
                    }
                    readPos = 0;
                    readEnd = 0;
                    var toRead = Math.Min(readBuf.Length, readCap);
                    var firstRead = await ReadFirstChunkAsync(readBuf, toRead);
                    readEnd = firstRead;
                    if (firstRead == toRead && readCap < MaxReadBufferSize)
                    {
                        readCap = Math.Min(readCap * 2, MaxReadBufferSize);
                    }
                }

                var frameTimeoutArmed = false;
                if (readEnd - readPos >= VsrHeader.HEADER_SIZE)
                {
                    Buffer.BlockCopy(readBuf!, readPos, header, 0, VsrHeader.HEADER_SIZE);
                    readPos += VsrHeader.HEADER_SIZE;
                }
                else
                {
                    var copied = readEnd - readPos;
                    Buffer.BlockCopy(readBuf!, readPos, header, 0, copied);
                    readPos = 0;
                    readEnd = 0;
                    frameCts.CancelAfter(_requestTimeoutMs);
                    frameTimeoutArmed = true;
                    await _stream.ReadExactlyAsync(header.AsMemory(copied), frameCts.Token);
                }

                if (VsrHeader.PeekCommand(header) == Command.Eviction)
                {
                    Interlocked.Add(ref _replyBytesRead, VsrHeader.HEADER_SIZE);
                    var eviction = VsrHeader.ReadEviction(header);
                    _logger.LogWarning("Consensus link evicted by the server: {Reason}", eviction.Reason);
                    var verdict = VsrReplyDecoder.ToException(eviction, _declaredProtocol);
                    throw new VsrSessionEvictedException(eviction.Reason, verdict);
                }
                if (VsrHeader.PeekCommand(header) != Command.Reply)
                {
                    Interlocked.Add(ref _replyBytesRead, VsrHeader.HEADER_SIZE);
                    throw VsrError.Exception(VsrError.INVALID_COMMAND, "Unexpected consensus frame on a client connection.");
                }
                var bodySize = VsrReplyDecoder.ReadBodySize(header);
                if (VsrHeader.HEADER_SIZE + (long)bodySize > _maxResponseFrameSize)
                {
                    Interlocked.Add(ref _replyBytesRead, VsrHeader.HEADER_SIZE);
                    throw VsrError.Exception(VsrError.INVALID_COMMAND, "Reply frame exceeds the configured maximum.");
                }
                var totalFrameBytes = VsrHeader.HEADER_SIZE + (long)bodySize;
                if (totalFrameBytes > readCap && readCap < MaxReadBufferSize)
                {
                    var targetCap = (int)Math.Min(totalFrameBytes, MaxReadBufferSize);
                    var rounded = (int)Math.Min(BitOperations.RoundUpToPowerOf2((uint)targetCap), (uint)MaxReadBufferSize);
                    readCap = Math.Max(readCap, rounded);
                }
                var requestId = BinaryPrimitives.ReadUInt64LittleEndian(header.AsSpan(VsrHeader.REPLY_REQUEST_ID_OFFSET));
                byte[]? buffer = null;
                byte[]? bodyArray = null;
                var bodyStart = 0;
                var zeroCopyFromReadBuf = false;
                var clearBuffer = true;
                try
                {
                    if (bodySize > 0)
                    {
                        var buffered = readEnd - readPos;
                        if (bodySize >= ZeroCopyHandoffThreshold && readBuf is not null
                            && buffered <= bodySize && readPos + bodySize <= readBuf.Length)
                        {
                            // Complete the frame directly in readBuf so large fetch replies avoid an extra rental and copy.
                            if (buffered < bodySize)
                            {
                                if (!frameTimeoutArmed)
                                {
                                    frameCts.CancelAfter(_requestTimeoutMs);
                                    frameTimeoutArmed = true;
                                }
                                await _stream.ReadExactlyAsync(readBuf.AsMemory(readEnd, bodySize - buffered), frameCts.Token);
                            }
                            bodyArray = readBuf;
                            bodyStart = readPos;
                            zeroCopyFromReadBuf = true;
                            readPos = 0;
                            readEnd = 0;
                        }
                        else
                        {
                            buffer = ArrayPool<byte>.Shared.Rent(bodySize);
                            bodyArray = buffer;
                            bodyStart = 0;
                            var toCopy = Math.Min(bodySize, buffered);
                            if (toCopy > 0)
                            {
                                Buffer.BlockCopy(readBuf!, readPos, buffer, 0, toCopy);
                                readPos += toCopy;
                            }
                            if (toCopy < bodySize)
                            {
                                if (!frameTimeoutArmed)
                                {
                                    frameCts.CancelAfter(_requestTimeoutMs);
                                    frameTimeoutArmed = true;
                                }
                                await _stream.ReadExactlyAsync(buffer.AsMemory(toCopy, bodySize - toCopy), frameCts.Token);
                            }
                        }
                    }

                    if (frameTimeoutArmed && !frameCts.TryReset())
                    {
                        frameCts.Dispose();
                        frameCts = CancellationTokenSource.CreateLinkedTokenSource(_lifetime.Token);
                    }

                    Interlocked.Add(ref _replyBytesRead, VsrHeader.HEADER_SIZE + bodySize);
                    PendingRequest? request;
                    lock (_gate)
                    {
                        _pending.TryGetValue(requestId, out request);
                        _replySilenceDeadline = _pending.Count > (request is null ? 0 : 1)
                            ? Environment.TickCount64 + _requestTimeoutMs : 0;
                        _waitingForActiveDeadlines = false;
                    }
                    if (request is null)
                    {
                        continue;
                    }
                    clearBuffer = request.ClearSensitiveReply;
                    var operation = VsrHeader.ReadReplyOperation(header);
                    if (operation.RequestOperation() != VsrOperations.ForCode(request.Code))
                    {
                        throw VsrError.Exception(VsrError.INVALID_COMMAND, "Reply operation does not match its request.");
                    }
                    VsrAttempt result;
                    IggyInvalidStatusCodeException? detached = null;
                    try
                    {
                        var committed = VsrHeader.ReadCommitted(header);
                        if (committed && !MatchesCommittedRequest(header, request))
                        {
                            throw VsrError.Exception(VsrError.INVALID_COMMAND, "Committed reply does not match the original request.");
                        }
                        var bodyMemory = bodyArray is null
                            ? ReadOnlyMemory<byte>.Empty
                            : bodyArray.AsMemory(bodyStart, bodySize);
                        var payload = VsrReplyDecoder.Decode(header, bodyMemory);
                        if (committed && (operation.IsMetadata() || operation == VsrOperation.DeleteSegments)
                            || request.Code == CommandCodes.GET_CONSUMER_GROUP_CODE)
                        {
                            _observeMetadataCommit?.Invoke(BinaryPrimitives.ReadUInt64LittleEndian(
                                header.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET)));
                        }
                        IMemoryOwner<byte> response;
                        if (payload.IsEmpty)
                        {
                            response = EmptyMemoryOwner.Instance;
                        }
                        else if (zeroCopyFromReadBuf)
                        {
                            var payloadOffset = bodyStart + (bodySize - payload.Length);
                            if (request.ClearSensitiveReply && payloadOffset > bodyStart)
                            {
                                Array.Clear(readBuf!, bodyStart, payloadOffset - bodyStart);
                            }
                            response = new PooledMemoryOwner(readBuf!, payloadOffset, payload.Length,
                                request.ClearSensitiveReply);
                            readBuf = null;
                        }
                        else
                        {
                            response = new PooledMemoryOwner(buffer!, bodySize - payload.Length, payload.Length,
                                request.ClearSensitiveReply);
                            buffer = null;
                        }
                        if (request.Code == CommandCodes.SYNC_CONSUMER_GROUP_CODE)
                        {
                            var commit = BinaryPrimitives.ReadUInt64LittleEndian(header.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET));
                            response = new SyncConsumerGroupReply(response, commit, () => _observeMetadataCommit?.Invoke(commit));
                        }
                        if (request.Code == CommandCodes.GET_CLUSTER_OPERATION_CODE)
                        {
                            response = new ClusterOperationReply(response, Protocol);
                        }
                        if (request.Code is CommandCodes.LOGIN_REGISTER_CODE or CommandCodes.LOGIN_REGISTER_WITH_PAT_CODE)
                        {
                            var cluster = BinaryPrimitives.ReadUInt128LittleEndian(
                                header.AsSpan(VsrHeader.CLUSTER_OFFSET));
                            response = new RegisterReply(response, cluster);
                        }
                        if (request.Code == CommandCodes.GET_CLUSTER_METADATA_CODE)
                        {
                            var commit = BinaryPrimitives.ReadUInt64LittleEndian(header.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET));
                            var cluster = BinaryPrimitives.ReadUInt128LittleEndian(
                                header.AsSpan(VsrHeader.CLUSTER_OFFSET));
                            response = new ClusterMetadataReply(response, commit, cluster);
                        }
                        result = VsrAttempt.Ok(response, committed);
                    }
                    catch (IggyInvalidStatusCodeException error)
                    {
                        error.CommandCode = request.Code;
                        if (error.Committed && (operation.IsMetadata() || operation == VsrOperation.DeleteSegments))
                        {
                            _observeMetadataCommit?.Invoke(BinaryPrimitives.ReadUInt64LittleEndian(
                                header.AsSpan(VsrHeader.REPLY_COMMIT_OFFSET)));
                        }
                        if (error.FromServer && !error.Committed && request.Code != CommandCodes.BIND_SESSION_CODE
                            && request.Session != 0
                            && error.StatusCode == VsrError.UNAUTHENTICATED)
                        {
                            detached = error;
                            // The verdict stays the cause, so a read in the rack tells a detached link of a bound
                            // session from a refusal of the request, which pauses the replica.
                            var refusal = new IggyInvalidStatusCodeException(VsrError.TRANSIENT_NOT_ACCEPTED,
                                "The server detached this connection from its session.", true, error);
                            refusal.CommandCode = request.Code;
                            result = VsrAttempt.Failed(true, refusal, true);
                        }
                        else
                        {
                            result = VsrAttempt.Failed(true, error, true);
                        }
                    }
                    lock (_gate)
                    {
                        if (_pending.TryGetValue(requestId, out var active) && ReferenceEquals(active, request))
                        {
                            _pending.Remove(requestId);
                        }
                        if (!request.Completion.TrySetResult(result))
                        {
                            result.Response?.Dispose();
                        }
                    }
                    detached ??= result.Error is IggyInvalidStatusCodeException
                    { FromServer: true, Committed: false, StatusCode: VsrError.STALE_CLIENT } stale ? stale : null;
                    if (detached is not null)
                    {
                        throw new IOException("The server detached this link from the session.", detached);
                    }
                }
                finally
                {
                    if (buffer is not null)
                    {
                        if (clearBuffer)
                        {
                            Array.Clear(buffer, 0, bodySize);
                        }
                        ArrayPool<byte>.Shared.Return(buffer);
                    }
                    else if (zeroCopyFromReadBuf && clearBuffer && readBuf is not null)
                    {
                        Array.Clear(readBuf, bodyStart, bodySize);
                    }
                }
            }
        }
        catch (Exception error)
        {
            Fail(error);
        }
        finally
        {
            frameCts.Dispose();
            if (readBuf is not null)
            {
                ArrayPool<byte>.Shared.Return(readBuf);
            }
        }
    }

    private async Task<int> ReadFirstChunkAsync(byte[] readBuf, int count)
    {
        var readValueTask = _stream.ReadAsync(readBuf.AsMemory(0, count), _lifetime.Token);
        if (readValueTask.IsCompletedSuccessfully)
        {
            var n = readValueTask.Result;
            if (n == 0)
            {
                throw new EndOfStreamException("Connection closed while reading consensus reply.");
            }
            return n;
        }

        var read = readValueTask.AsTask();
        while (true)
        {
            long waitMs;
            lock (_gate)
            {
                var now = Environment.TickCount64;
                waitMs = _replySilenceDeadline > 0
                    ? Math.Clamp(_replySilenceDeadline - now, 1, _requestTimeoutMs)
                    : _requestTimeoutMs;
            }
            try
            {
                var n = await read.WaitAsync(TimeSpan.FromMilliseconds(waitMs), _lifetime.Token);
                if (n == 0)
                {
                    throw new EndOfStreamException("Connection closed while reading consensus reply.");
                }
                return n;
            }
            catch (TimeoutException)
            {
                lock (_gate)
                {
                    var now = Environment.TickCount64;
                    if (_replySilenceDeadline == 0 || _replySilenceDeadline > now)
                    {
                        continue;
                    }
                    if (!_waitingForActiveDeadlines)
                    {
                        // Later arrivals must not keep a silent connection alive indefinitely.
                        _waitingForActiveDeadlines = true;
                        foreach (var request in _pending.Values)
                        {
                            if (request.Started)
                            {
                                _replySilenceDeadline = Math.Max(_replySilenceDeadline, request.Deadline);
                            }
                        }
                        if (_replySilenceDeadline > now)
                        {
                            continue;
                        }
                    }
                }
                throw new IOException("The connection stopped replying before its requests completed.");
            }
        }
    }

    private static bool MatchesCommittedRequest(ReadOnlySpan<byte> header, PendingRequest request)
    {
        var op = BinaryPrimitives.ReadUInt64LittleEndian(header[VsrHeader.REPLY_OP_OFFSET..]);
        return BinaryPrimitives.ReadUInt128LittleEndian(header[VsrHeader.REPLY_CLIENT_OFFSET..]) == request.ClientId
            && BinaryPrimitives.ReadUInt128LittleEndian(header[VsrHeader.REPLY_CHECKSUM_OFFSET..]) == request.RequestChecksum
            && BinaryPrimitives.ReadUInt64LittleEndian(header[VsrHeader.REPLY_INCARNATION_OFFSET..]) == request.Incarnation
            && op != 0 && op == BinaryPrimitives.ReadUInt64LittleEndian(header[VsrHeader.REPLY_COMMIT_OFFSET..]);
    }

    private void Fail(Exception error, bool notify = true)
    {
        if (error is OperationCanceledException && !_lifetime.IsCancellationRequested)
        {
            error = new IOException("Consensus frame transfer timed out.", error);
        }
        lock (_gate)
        {
            if (_failure is not null)
            {
                return;
            }
            _failure = error;
            _writes.Writer.TryComplete(error);
            foreach (var request in _pending.Values)
            {
                request.Completion.TrySetResult(VsrAttempt.Failed(true, error, request.Started));
            }
            _pending.Clear();
        }
        _lifetime.Cancel();
        _stream.Dispose();
        _closed.TrySetResult();
        if (notify)
        {
            _onDropped(this);
        }
    }
}

internal sealed class ClusterOperationReply(IMemoryOwner<byte> reply, uint protocol) : IMemoryOwner<byte>
{
    public Memory<byte> Memory => reply.Memory;

    internal uint Protocol => protocol;

    public void Dispose() => reply.Dispose();
}

internal sealed class RegisterReply(IMemoryOwner<byte> reply, UInt128 cluster) : IMemoryOwner<byte>
{
    public Memory<byte> Memory => reply.Memory;

    internal UInt128 Cluster => cluster;

    public void Dispose() => reply.Dispose();
}

internal sealed class ClusterMetadataReply(IMemoryOwner<byte> reply, ulong commit, UInt128 cluster = default)
    : IMemoryOwner<byte>
{
    public Memory<byte> Memory => reply.Memory;

    internal ulong Commit => commit;

    internal UInt128 Cluster => cluster;

    public void Dispose() => reply.Dispose();
}

/// <summary>A correlated attempt outcome. Committed is independent of a successful weak acknowledgement.</summary>
internal readonly record struct VsrAttempt(
    bool Encoded,
    IMemoryOwner<byte>? Response,
    Exception? Error,
    bool RequestStarted,
    bool Committed = false)
{
    public static VsrAttempt Ok(IMemoryOwner<byte> response, bool committed = false) =>
        new(true, response, null, true, committed);

    public static VsrAttempt Failed(bool encoded, Exception error, bool requestStarted) =>
        new(encoded, null, error, requestStarted, error is IggyInvalidStatusCodeException { Committed: true });
}

/// <summary>Shared empty reply payload. Disposes to nothing, so it is safe to hand out repeatedly.</summary>
internal sealed class EmptyMemoryOwner : IMemoryOwner<byte>
{
    public static readonly EmptyMemoryOwner Instance = new();

    private EmptyMemoryOwner()
    {
    }

    public Memory<byte> Memory => Memory<byte>.Empty;

    public void Dispose()
    {
    }
}

/// <summary>
///     Owns a pooled buffer while exposing only the decoded payload slice inside it. A buffer that carried a
///     credential is zeroed on the way back to the pool so the secret cannot resurface in a later rental.
/// </summary>
internal sealed class PooledMemoryOwner(byte[] buffer, int start, int length, bool clearOnReturn = false)
    : IMemoryOwner<byte>
{
    private int _disposed;

    public Memory<byte> Memory => buffer.AsMemory(start, length);

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            if (clearOnReturn)
            {
                Array.Clear(buffer, start, length);
            }
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }
}
