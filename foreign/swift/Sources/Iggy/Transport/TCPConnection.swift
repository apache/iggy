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

import Foundation
import NIOConcurrencyHelpers
import NIOCore
import NIOPosix
import NIOSSL
import NIOTLS

/// Thrown when a caller was cancelled before its frame was written to the
/// socket, so callers know nothing reached the server and no lane needs to
/// retain the write.
struct CancelledBeforeWriteError: Error {}

/// One complete consensus frame as read off the wire, backed by a zero-copy
/// `ByteBuffer` slice of the network read buffer.
struct RawFrame: Sendable {
    let buffer: ByteBuffer

    init(buffer: ByteBuffer) {
        self.buffer = buffer
    }

    init(header: [UInt8], body: [UInt8]) {
        var buf = ByteBufferAllocator().buffer(capacity: header.count + body.count)
        buf.writeBytes(header)
        buf.writeBytes(body)
        self.buffer = buf
    }

    var header: [UInt8] {
        buffer.getBytes(at: buffer.readerIndex, length: min(VSRFrame.headerSize, buffer.readableBytes)) ?? []
    }

    var body: [UInt8] {
        let headerLen = min(VSRFrame.headerSize, buffer.readableBytes)
        return buffer.getBytes(at: buffer.readerIndex + headerLen, length: buffer.readableBytes - headerLen) ?? []
    }
}

/// Checked on the connection's event loop right before a frame is written.
/// Returning an error refuses the write locally without putting bytes on the
/// wire.
typealias PreWriteFence = @Sendable () -> IggyError?

/// Thrown when a ``PreWriteFence`` refuses a frame before it is written.
struct PreWriteRefusalError: Error {
    let error: IggyError
}

/// A transport that carries consensus frames to one endpoint, as `MuxLink` in
/// the Rust SDK.
///
/// One connection carries many requests at once. A reply names the request it
/// answers, so it reaches the caller of that request in whatever order the
/// server answers.
protocol IggyConnection: AnyObject, Sendable {
    var localAddress: String? { get }
    /// The address that the connection reached, as `host:port`. A name with
    /// an address for each node reaches any of them, so only this tells the
    /// node.
    var remoteAddress: String? { get }
    /// Whether the connection still takes requests. It stays open when a
    /// request ends alone, such as one that ran out of time.
    var isOpen: Bool { get }
    /// Writes a frame and waits at most `timeout` for the reply with its
    /// request id. ``IggyErrorCode/notConnected`` means that the frame was
    /// never written, ``IggyErrorCode/disconnected`` that it was and that no
    /// reply came. An eviction answers every request in flight and closes the
    /// connection. The server refuses a read with a reply, so a deferred
    /// request never causes an eviction that ends the session or the binding
    /// of the connection. Such an eviction only takes the connection from it,
    /// and it ends as ``IggyErrorCode/disconnected``: a committing one may
    /// have stored its offset before, so its outcome is unknown, as in the
    /// Rust SDK.
    ///
    /// A request that ran out of time or whose caller was cancelled ends
    /// alone, and the connection drops its late reply. The server drops a
    /// deferred one once the frame of `cancellation` follows it. A cancelled
    /// caller of a request that ``DeferredCancellation/isAnswered`` waits for
    /// its one reply, any other gets `CancellationError`. The frame keeps its
    /// place among the ``TCPConnection/maxQueuedWrites`` frames that wait to
    /// be written until it is written, also after its caller left. A request
    /// waits for a place until `timeout`.
    ///
    /// The connection closes with a request that names no session: request
    /// ids repeat until a session is bound, so its late reply would answer
    /// the next request. It closes with a logout too, which can end the
    /// session of the connection before its reply. It also closes when the
    /// peer went silent, see ``ExchangeHandler``.
    func exchange(_ frame: [UInt8], timeout: Duration, cancellation: DeferredCancellation?) async throws -> RawFrame
    func exchange(_ frame: [UInt8], timeout: Duration, cancellation: DeferredCancellation?, beforeWrite: PreWriteFence?) async throws -> RawFrame
    func exchange(
        _ frame: ByteBuffer, requestID: UInt64, hasSession: Bool, isLogout: Bool, timeout: Duration,
        cancellation: DeferredCancellation?, beforeWrite: PreWriteFence?
    ) async throws -> RawFrame
    /// Ends the deferred requests in flight as lost, because the session that
    /// they read for ended. The committing ones go on unless `committing` is
    /// set, as the server answers them once, and so do all other requests.
    /// `committing` is set when the client ends the session that the server
    /// still holds: each request is cancelled on the server at once, so none
    /// stores an offset while the connection goes on with other requests, and
    /// no deferred request goes out on the connection after.
    func endDeferredRequests(committing: Bool)
    func retire() async
    func close() async
}

/// The command 108 frame that cancels a deferred request.
struct DeferredCancellation: Sendable {
    let frame: ByteBuffer
    /// A committing request answers its cancellation once: with
    /// `transientNotAccepted` when nothing was stored, or with its messages
    /// when its read committed first. Any other request is not answered.
    let isAnswered: Bool

    init(frame: ByteBuffer, isAnswered: Bool) {
        self.frame = frame
        self.isAnswered = isAnswered
    }

    init(frame: [UInt8], isAnswered: Bool) {
        var buf = ByteBufferAllocator().buffer(capacity: frame.count)
        buf.writeBytes(frame)
        self.frame = buf
        self.isAnswered = isAnswered
    }
}

extension IggyConnection {
    func retire() async {
        await close()
    }

    func exchange(_ frame: [UInt8], timeout: Duration) async throws -> RawFrame {
        try await exchange(frame, timeout: timeout, cancellation: nil)
    }

    func exchange(_ frame: [UInt8], timeout: Duration, cancellation: DeferredCancellation?, beforeWrite: PreWriteFence?) async throws -> RawFrame {
        if let refusal = beforeWrite?() { throw PreWriteRefusalError(error: refusal) }
        return try await exchange(frame, timeout: timeout, cancellation: cancellation)
    }

    func exchange(
        _ frame: ByteBuffer, requestID: UInt64, hasSession: Bool, isLogout: Bool, timeout: Duration,
        cancellation: DeferredCancellation?, beforeWrite: PreWriteFence?
    ) async throws -> RawFrame {
        let bytes = frame.getBytes(at: frame.readerIndex, length: frame.readableBytes) ?? []
        return try await exchange(bytes, timeout: timeout, cancellation: cancellation, beforeWrite: beforeWrite)
    }
}

/// A dialer that produces connections; swapped out by tests.
protocol IggyConnector: Sendable {
    func connect(to endpoint: Endpoint, tls: TLSOptions?, timeout: Duration, noDelay: Bool) async throws -> any IggyConnection
}

/// The NIO-backed dialer used in production.
struct NIOConnector: IggyConnector {
    func connect(to endpoint: Endpoint, tls: TLSOptions?, timeout: Duration, noDelay: Bool) async throws -> any IggyConnection {
        try await TCPConnection.connect(to: endpoint, tls: tls, timeout: timeout, noDelay: noDelay)
    }
}

/// A TCP connection, optionally wrapped in TLS, speaking the consensus
/// framing. Backed by SwiftNIO so the same code runs on Apple platforms and
/// Linux.
final class TCPConnection: IggyConnection, @unchecked Sendable {
    /// The requests that wait for a reply on one connection at once, as
    /// `MAX_PENDING_PER_LINK` in the Rust SDK. It matches
    /// `message_bus.client_queue_capacity`, the most requests the server runs
    /// at once for one connection.
    static let maxRequestsInFlight = 256
    /// The frames that wait to be written at once, as `LINK_WRITE_QUEUE` in
    /// the Rust SDK. A peer that reads nothing holds at most these in the
    /// client.
    static let maxQueuedWrites = 32

    private let channel: Channel
    private let handler: ExchangeHandler
    private let capacity = AsyncSemaphore(permits: TCPConnection.maxRequestsInFlight)
    private let queuedWrites = AsyncSemaphore(permits: TCPConnection.maxQueuedWrites)
    let localAddress: String?
    let remoteAddress: String?
    var isOpen: Bool { handler.isOpen }

    private init(channel: Channel, handler: ExchangeHandler) {
        self.channel = channel
        self.handler = handler
        localAddress = channel.localAddress.map(Self.describe)
        remoteAddress = channel.remoteAddress.map(Self.describe)
    }

    private static func describe(_ address: SocketAddress) -> String {
        switch address {
        case .v4(let v4): "\(v4.host):\(address.port ?? 0)"
        case .v6(let v6): "[\(v6.host)]:\(address.port ?? 0)"
        case .unixDomainSocket: address.description
        }
    }

    static func connect(
        to endpoint: Endpoint, tls: TLSOptions?, timeout: Duration, noDelay: Bool,
        configureChannel: @escaping @Sendable (Channel) throws -> Void = { _ in }
    ) async throws -> TCPConnection {
        let sslContext: NIOSSLContext?
        if let tls {
            sslContext = try tls.makeContext()
        } else {
            sslContext = nil
        }
        let handler = ExchangeHandler()
        // One deadline bounds the whole dial, the TLS handshake included.
        let deadline = ContinuousClock.now + timeout
        // TCP_NODELAY lives at the TCP level; the socket-level shorthand would
        // set SO_DEBUG instead, which Linux refuses without CAP_NET_ADMIN.
        let noDelayValue: ChannelOptions.Types.SocketOption.Value = noDelay ? 1 : 0

        struct DialState {
            var channels: [Channel] = []
            var continuation: CheckedContinuation<Channel, Error>?
            var cancelled = false
        }
        let dialState = NIOLockedValueBox(DialState())

        let bootstrap = ClientBootstrap(group: MultiThreadedEventLoopGroup.singleton)
            .channelOption(.tcpOption(.tcp_nodelay), value: noDelayValue)
            .channelOption(.recvAllocator, value: AdaptiveRecvByteBufferAllocator(minimum: 2048, initial: 65536, maximum: 2 * 1024 * 1024))
            .channelOption(.writeBufferWaterMark, value: ChannelOptions.Types.WriteBufferWaterMark(low: 512 * 1024, high: 2 * 1024 * 1024))
            .connectTimeout(.nanoseconds(timeout.nanosecondsClamped))
            .channelInitializer { channel in
                let alreadyCancelled = dialState.withLockedValue { state -> Bool in
                    if state.cancelled {
                        return true
                    }
                    state.channels.append(channel)
                    return false
                }
                if alreadyCancelled {
                    channel.close(promise: nil)
                    return channel.eventLoop.makeFailedFuture(CancellationError())
                }
                return channel.eventLoop.makeCompletedFuture {
                    if let sslContext {
                        let serverHostname = tls?.serverName(for: endpoint)
                        let sslHandler = try NIOSSLClientHandler(context: sslContext, serverHostname: serverHostname)
                        try channel.pipeline.syncOperations.addHandler(sslHandler)
                    }
                    try channel.pipeline.syncOperations.addHandler(ByteToMessageHandler(FrameDecoder()))
                    try channel.pipeline.syncOperations.addHandler(handler)
                    try configureChannel(channel)
                }
            }
        try Task.checkCancellation()
        let channel: Channel = try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Channel, Error>) in
                let alreadyCancelled = dialState.withLockedValue { state -> Bool in
                    if state.cancelled {
                        return true
                    }
                    state.continuation = continuation
                    return false
                }
                if alreadyCancelled {
                    continuation.resume(throwing: CancellationError())
                    return
                }
                bootstrap.connect(host: endpoint.host, port: endpoint.port).whenComplete { result in
                    let (taken, cancelled) = dialState.withLockedValue { state -> (CheckedContinuation<Channel, Error>?, Bool) in
                        let cont = state.continuation
                        state.continuation = nil
                        return (cont, state.cancelled)
                    }
                    switch result {
                    case .success(let ch):
                        if let taken, !cancelled {
                            taken.resume(returning: ch)
                        } else {
                            ch.close(promise: nil)
                        }
                    case .failure(let error):
                        if let taken {
                            taken.resume(
                                throwing: cancelled
                                    ? CancellationError()
                                    : IggyError(.cannotEstablishConnection, context: "\(endpoint): \(error)"))
                        }
                    }
                }
            }
        } onCancel: {
            let (taken, channels) = dialState.withLockedValue { state -> (CheckedContinuation<Channel, Error>?, [Channel]) in
                state.cancelled = true
                let cont = state.continuation
                state.continuation = nil
                let channels = state.channels
                state.channels.removeAll()
                return (cont, channels)
            }
            for ch in channels {
                ch.close(promise: nil)
            }
            taken?.resume(throwing: CancellationError())
        }
        if Task.isCancelled {
            try? await channel.close().get()
            throw CancellationError()
        }
        if sslContext != nil {
            // The handshake completes asynchronously after connect; waiting for
            // it here means a failed handshake is reported by the dial rather
            // than by the first request.
            do {
                try await handler.handshakeDone(on: channel, within: deadline - ContinuousClock.now)
            } catch is CancellationError {
                try? await channel.close().get()
                throw CancellationError()
            } catch {
                try? await channel.close().get()
                throw IggyError(.cannotEstablishConnection, context: "TLS handshake with \(endpoint) failed: \(error)")
            }
        }
        return TCPConnection(channel: channel, handler: handler)
    }

    func exchange(_ frame: [UInt8], timeout: Duration, cancellation: DeferredCancellation?) async throws -> RawFrame {
        do {
            return try await exchange(frame, timeout: timeout, cancellation: cancellation, beforeWrite: nil)
        } catch is CancelledBeforeWriteError {
            throw CancellationError()
        }
    }

    func exchange(
        _ frame: [UInt8], timeout: Duration, cancellation: DeferredCancellation?, beforeWrite: PreWriteFence?
    ) async throws -> RawFrame {
        var buf = channel.allocator.buffer(capacity: frame.count)
        buf.writeBytes(frame)
        let id = VSRFrame.readRequestID(frame[...]) ?? 0
        let hasSession = VSRFrame.readRequestSession(frame[...]).map { $0 != 0 } ?? false
        let isLogout = VSRFrame.readRequestOperation(frame[...]) == .logout
        return try await exchange(
            buf, requestID: id, hasSession: hasSession, isLogout: isLogout, timeout: timeout, cancellation: cancellation, beforeWrite: beforeWrite)
    }

    func exchange(
        _ frame: ByteBuffer, requestID: UInt64, hasSession: Bool, isLogout: Bool, timeout: Duration,
        cancellation: DeferredCancellation?, beforeWrite: PreWriteFence?
    ) async throws -> RawFrame {
        if Task.isCancelled {
            throw CancelledBeforeWriteError()
        }
        let deadline = ContinuousClock.now + timeout
        try await Self.take(capacity, until: deadline) { "\(Self.maxRequestsInFlight) requests waited on the connection for \(timeout)" }
        defer { capacity.release(1) }
        // The place goes back once the frame is written, not when its caller
        // leaves: a frame cannot be taken back from the socket.
        try await Self.take(queuedWrites, until: deadline) { "\(Self.maxQueuedWrites) frames waited to be written for \(timeout)" }
        let request = PendingRequest(id: requestID, hasSession: hasSession, isLogout: isLogout, cancellation: cancellation)
        let channel = self.channel
        let handler = self.handler
        let queuedWrites = self.queuedWrites
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (caller: CheckedContinuation<RawFrame, Error>) in
                channel.eventLoop.execute {
                    handler.send(request, frame, timeout: deadline - .now, on: channel, beforeWrite: beforeWrite, replyTo: caller) {
                        queuedWrites.release(1)
                    }
                }
            }
        } onCancel: {
            channel.eventLoop.execute {
                handler.cancel(request, on: channel)
            }
        }
    }

    func endDeferredRequests(committing: Bool) {
        channel.eventLoop.execute { [channel, handler] in
            handler.endDeferredRequests(committing: committing, on: channel)
        }
    }

    func retire() async {
        try? await channel.eventLoop.submit { [channel, handler] in
            handler.retire(on: channel)
        }.get()
    }

    func close() async {
        channel.eventLoop.execute { [channel, handler] in
            handler.abort(with: IggyError(.disconnected, context: "the client closed the connection"), on: channel)
        }
        try? await channel.closeFuture.get()
    }

    /// A client dropped without a shutdown must not leave its socket open.
    deinit {
        if handler.isOpen { channel.close(promise: nil) }
    }

    /// Takes a permit of `semaphore`, waiting for it until `deadline`. A
    /// request that finds none by then was never written.
    private static func take(_ semaphore: AsyncSemaphore, until deadline: ContinuousClock.Instant, refusal: () -> String) async throws {
        if !semaphore.tryAcquire(1) {
            do {
                guard try await semaphore.acquire(1, deadline: deadline) else {
                    throw IggyError(.notConnected, context: refusal())
                }
            } catch is CancellationError {
                throw CancelledBeforeWriteError()
            }
        }
    }
}

/// Splits the byte stream into frames: a fixed 256-byte header whose size
/// field says how many body bytes follow. Caches the validated frame length
/// across partial reads and pre-sizes the cumulation buffer once per frame so
/// multi-MiB replies avoid repeated reallocations and copies.
final class FrameDecoder: ByteToMessageDecoder {
    typealias InboundOut = RawFrame

    private var expectedFrameSize = 0

    func decode(context: ChannelHandlerContext, buffer: inout ByteBuffer) throws -> DecodingState {
        if expectedFrameSize == 0 {
            guard buffer.readableBytes >= VSRFrame.headerSize else {
                return .needMoreData
            }
            // Compared as `UInt32` so a hostile size never traps a 32-bit `Int`.
            guard let size = buffer.getInteger(at: buffer.readerIndex + VSRFrame.ReplyOffset.size, endianness: .little, as: UInt32.self),
                size >= UInt32(VSRFrame.headerSize), size <= UInt32(VSRFrame.maxFrameSize)
            else {
                throw IggyError(.invalidCommand, context: "reply declares an invalid frame size")
            }
            expectedFrameSize = Int(size)
        }
        if buffer.readableBytes < expectedFrameSize {
            let needed = expectedFrameSize - buffer.readableBytes
            if buffer.writableBytes < needed {
                buffer.reserveCapacity(minimumWritableBytes: needed)
            }
            return .needMoreData
        }
        guard let slice = buffer.readSlice(length: expectedFrameSize) else {
            return .needMoreData
        }
        expectedFrameSize = 0
        context.fireChannelRead(wrapInboundOut(RawFrame(buffer: slice)))
        return .continue
    }

    func decodeLast(context: ChannelHandlerContext, buffer: inout ByteBuffer, seenEOF: Bool) throws -> DecodingState {
        try decode(context: context, buffer: &buffer)
    }
}

/// A request on its way over a connection. Once its caller hands it over,
/// only the event loop of the connection touches it.
final class PendingRequest: @unchecked Sendable {
    let id: UInt64
    /// Whether the frame names a session. Without one, request ids repeat.
    let hasSession: Bool
    /// A logout can end the session of the connection before its reply.
    let isLogout: Bool
    let cancellation: DeferredCancellation?
    fileprivate var caller: CheckedContinuation<RawFrame, Error>?
    fileprivate var timer: Scheduled<Void>?
    /// The place of the frame among the requests written to the connection.
    fileprivate var order: UInt64 = 0
    /// How often the connection had read before the frame was written.
    fileprivate var readsBefore: UInt64 = 0
    fileprivate var isCancelled = false
    fileprivate var isCancelledOnServer = false

    init(id: UInt64, hasSession: Bool, isLogout: Bool, cancellation: DeferredCancellation?) {
        self.id = id
        self.hasSession = hasSession
        self.isLogout = isLogout
        self.cancellation = cancellation
    }

    init(_ frame: [UInt8], cancellation: DeferredCancellation?) {
        id = VSRFrame.readRequestID(frame[...]) ?? 0
        hasSession = VSRFrame.readRequestSession(frame[...]).map { $0 != 0 } ?? false
        isLogout = VSRFrame.readRequestOperation(frame[...]) == .logout
        self.cancellation = cancellation
    }

    fileprivate func end(with result: Result<RawFrame, any Error>) {
        timer?.cancel()
        timer = nil
        caller?.resume(with: result)
        caller = nil
    }
}

/// Hands each reply to the caller of the request it answers. Everything but
/// ``isOpen`` runs on the event loop of the channel.
///
/// A peer that is gone can leave the connection open, so a request that runs
/// out of time is the sign of it. It is no proof: one reply can be lost, and a
/// server that holds a poll sends nothing for minutes. So the connection
/// closes only if no byte arrived since that request was written, and then
/// only if nothing else waits, or if the silence had already ended an earlier
/// request before this one was written.
final class ExchangeHandler: ChannelInboundHandler, @unchecked Sendable {
    typealias InboundIn = RawFrame

    /// The requests that are written and not answered, by request id.
    private var waiting: [UInt64: PendingRequest] = [:]
    private var retiring = false
    private var highestRequestID: UInt64 = 0
    /// Counts the requests written.
    private var writes: UInt64 = 0
    /// Counts the times that bytes arrived, whole frames or not.
    private var reads: UInt64 = 0
    /// ``writes`` when the silence that still lasts ended its first request.
    private var silentSince: UInt64?
    private var handshake: CheckedContinuation<Void, Error>?
    private var handshakeDeadline: Scheduled<Void>?
    private var handshakeComplete = false
    private var handshakeCancelled = false
    /// Set once the client ended the session of the deferred requests, so no
    /// other one is written.
    private var refusesDeferredRequests = false
    /// Why the connection ended, nil while it is open. Set before the callers
    /// of the lost requests resume, so they find it closed.
    private let closeError = NIOLockedValueBox<IggyError?>(nil)

    var isOpen: Bool { closeError.withLockedValue { $0 == nil } }

    /// Writes a request and arms the deadline of its reply. `written` runs
    /// once the frame left for the socket, or once it never will.
    func send(
        _ request: PendingRequest, _ frame: ByteBuffer, timeout: Duration, on channel: Channel, beforeWrite: PreWriteFence? = nil,
        replyTo caller: CheckedContinuation<RawFrame, Error>,
        written: @escaping @Sendable () -> Void
    ) {
        func refuse(_ error: any Error) {
            written()
            caller.resume(throwing: error)
        }
        if request.isCancelled {
            refuse(CancelledBeforeWriteError())
            return
        }
        // Nothing of a request refused here was written, so it is safe to send
        // again on another connection.
        if let cause = closeError.withLockedValue({ $0 }) {
            refuse(IggyError(.notConnected, context: "the connection closed before the request was written: \(cause)"))
            return
        }
        if request.cancellation != nil, refusesDeferredRequests {
            refuse(IggyError(.notConnected, context: "the session of the deferred request ended before it was written"))
            return
        }
        guard timeout > .zero else {
            refuse(IggyError(.notConnected, context: "the deadline passed before the request was written"))
            return
        }
        guard waiting[request.id] == nil else {
            // Two requests with one id could not tell their replies apart.
            refuse(IggyError(.invalidCommand, context: "request \(request.id) already waits for its reply on this connection"))
            return
        }
        if let refusal = beforeWrite?() {
            refuse(PreWriteRefusalError(error: refusal))
            return
        }
        writes += 1
        request.order = writes
        request.readsBefore = reads
        request.caller = caller
        request.timer = channel.eventLoop.scheduleTask(in: .nanoseconds(timeout.nanosecondsClamped)) { [self] in
            expire(request, after: timeout, on: channel)
        }
        waiting[request.id] = request
        highestRequestID = max(highestRequestID, request.id)
        write(frame, on: channel, then: written)
    }

    /// Ends the request of a caller that stopped waiting. One that is not
    /// written yet never will be. The server answers a cancelled committing
    /// request once, so that request keeps waiting for its reply.
    func cancel(_ request: PendingRequest, on channel: Channel) {
        request.isCancelled = true
        guard waiting[request.id] === request else {
            return
        }
        if request.cancellation?.isAnswered == true {
            cancelOnServer(request, on: channel)
        } else {
            abandon(request, with: CancellationError(), on: channel)
        }
    }

    private func expire(_ request: PendingRequest, after timeout: Duration, on channel: Channel) {
        let error = IggyError(.disconnected, context: "timed out after \(timeout) waiting for the reply")
        if request.readsBefore == reads {
            if waiting.count == 1 || silentSince.map({ $0 < request.order }) ?? false {
                abort(with: error, on: channel)
                return
            }
            silentSince = silentSince ?? writes
        }
        abandon(request, with: error, on: channel)
    }

    /// Ends a request without its reply, which is dropped if it still comes.
    private func abandon(_ request: PendingRequest, with error: any Error, on channel: Channel) {
        waiting[request.id] = nil
        if !request.hasSession {
            abort(with: IggyError(.disconnected, context: "a request without a session ended before its reply"), on: channel)
        } else if request.isLogout {
            // No request goes over a connection whose session is unknown.
            abort(with: IggyError(.disconnected, context: "a logout ended before its reply"), on: channel)
        } else {
            cancelOnServer(request, on: channel)
        }
        request.end(with: .failure(error))
        closeIfDrained(on: channel)
    }

    /// Tells the server once that nobody waits for a deferred request.
    private func cancelOnServer(_ request: PendingRequest, on channel: Channel) {
        guard let cancellation = request.cancellation, !request.isCancelledOnServer else {
            return
        }
        request.isCancelledOnServer = true
        write(cancellation.frame, on: channel)
    }

    func retire(on channel: Channel) {
        guard isOpen else { return }
        retiring = true
        closeError.withLockedValue { $0 = IggyError(.disconnected, context: "the session ended") }
        endDeferredRequests(committing: false, on: channel)
    }

    private func closeIfDrained(on channel: Channel) {
        if retiring && waiting.isEmpty {
            channel.close(promise: nil)
        }
    }

    /// See ``IggyConnection/endDeferredRequests(committing:)``.
    func endDeferredRequests(committing: Bool, on channel: Channel) {
        if committing {
            refusesDeferredRequests = true
        }
        for request in waiting.values {
            if let cancellation = request.cancellation, committing || !cancellation.isAnswered {
                waiting[request.id] = nil
                if committing {
                    cancelOnServer(request, on: channel)
                }
                request.end(with: .failure(IggyError(.disconnected, context: "the session of the deferred request ended")))
            }
        }
        closeIfDrained(on: channel)
    }

    /// Writes `frame` directly without copying into a second `ByteBuffer`.
    /// `written` runs once it left for the socket or failed to.
    private func write(_ frame: ByteBuffer, on channel: Channel, then written: (@Sendable () -> Void)? = nil) {
        channel.writeAndFlush(frame).whenComplete { [self] result in
            written?()
            if case .failure(let error) = result {
                abort(with: IggyError(.disconnected, context: "write failed: \(error)"), on: channel)
            }
        }
    }

    /// Fails every request in flight and closes the channel.
    func abort(with error: IggyError, on channel: Channel) {
        markClosed(with: error) { _ in .failure(error) }
        channel.close(promise: nil)
    }

    /// Ends every request in flight with `outcome` of it.
    private func markClosed(with error: IggyError, ending outcome: (PendingRequest) -> Result<RawFrame, any Error>) {
        closeError.withLockedValue { $0 = $0 ?? error }
        endHandshake(with: .failure(error))
        let ended = waiting.values
        waiting = [:]
        for request in ended {
            request.end(with: outcome(request))
        }
    }

    /// Waits for the TLS handshake for at most `timeout`. A peer that accepts
    /// the connection and never answers the ClientHello must not hold the
    /// dial open, and task cancellation ends the wait and closes the channel.
    func handshakeDone(on channel: Channel, within timeout: Duration) async throws {
        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
                channel.eventLoop.execute { [self] in
                    if handshakeCancelled {
                        continuation.resume(throwing: CancellationError())
                        channel.close(promise: nil)
                    } else if handshakeComplete {
                        continuation.resume()
                    } else if let cause = closeError.withLockedValue({ $0 }) {
                        continuation.resume(throwing: cause)
                    } else if timeout <= .zero {
                        let error = IggyError(.disconnected, context: "the handshake did not complete in time")
                        continuation.resume(throwing: error)
                        abort(with: error, on: channel)
                    } else {
                        handshake = continuation
                        handshakeDeadline = channel.eventLoop.scheduleTask(in: .nanoseconds(timeout.nanosecondsClamped)) { [self] in
                            abort(with: IggyError(.disconnected, context: "the handshake did not complete in time"), on: channel)
                        }
                    }
                }
            }
        } onCancel: {
            channel.eventLoop.execute { [self] in
                handshakeCancelled = true
                endHandshake(with: .failure(CancellationError()))
                channel.close(promise: nil)
            }
        }
    }

    private func endHandshake(with result: Result<Void, Error>) {
        handshakeDeadline?.cancel()
        handshakeDeadline = nil
        handshake?.resume(with: result)
        handshake = nil
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        let frame = unwrapInboundIn(data)
        let buffer = frame.buffer
        switch VSRFrame.peekCommand(buffer) {
        case .reply:
            let requestID = VSRFrame.readReplyRequestID(buffer) ?? .max
            if let request = waiting.removeValue(forKey: requestID) {
                request.end(with: .success(frame))
                closeIfDrained(on: context.channel)
            } else if requestID > highestRequestID {
                // Not the late reply of a request that ended without it.
                abort(with: IggyError(.disconnected, context: "the peer answered request \(requestID), which was never sent"), on: context.channel)
            }
        case .eviction:
            // The server attaches the connection to no session any more.
            let eviction = VSRFrame.readEviction(buffer)
            let reason = eviction.map { "\($0.error)" } ?? "no reason"
            let error = IggyError(.disconnected, context: "the server evicted the connection: \(reason)")
            let detaches = eviction.map { $0.error.code == .unauthenticated || $0.error.code == .staleClient } ?? false
            markClosed(with: error) { request in
                // A deferred request did not cause it, see `IggyConnection.exchange`.
                detaches && request.cancellation != nil ? .failure(error) : .success(frame)
            }
            context.channel.close(promise: nil)
        default:
            abort(with: IggyError(.disconnected, context: "the peer sent a frame that is neither a reply nor an eviction"), on: context.channel)
        }
    }

    func channelReadComplete(context: ChannelHandlerContext) {
        reads += 1
        silentSince = nil
        context.fireChannelReadComplete()
    }

    func userInboundEventTriggered(context: ChannelHandlerContext, event: Any) {
        if case .handshakeCompleted = event as? TLSUserEvent {
            handshakeComplete = true
            endHandshake(with: .success(()))
        }
        context.fireUserInboundEventTriggered(event)
    }

    func errorCaught(context: ChannelHandlerContext, error: Error) {
        abort(with: (error as? IggyError) ?? IggyError(.disconnected, context: "\(error)"), on: context.channel)
    }

    func channelInactive(context: ChannelHandlerContext) {
        let error = IggyError(.disconnected, context: "connection closed by the peer")
        markClosed(with: error) { _ in .failure(error) }
        context.fireChannelInactive()
    }
}
