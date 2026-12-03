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

/// One complete consensus frame as read off the wire.
struct RawFrame: Sendable {
    let header: [UInt8]
    let body: [UInt8]
}

/// A transport that carries consensus frames to one endpoint, as `MuxLink` in
/// the Rust SDK.
///
/// One connection carries many requests at once. A reply names the request it
/// answers, so it reaches the caller of that request in whatever order the
/// server answers.
protocol IggyConnection: AnyObject, Sendable {
    var localAddress: String? { get }
    /// Whether the connection still takes requests. It stays open when a
    /// request ends alone, such as one that ran out of time.
    var isOpen: Bool { get }
    /// Writes a frame and waits at most `timeout` for the reply with its
    /// request id. ``IggyErrorCode/notConnected`` means that the frame was
    /// never written, ``IggyErrorCode/disconnected`` that it was and that no
    /// reply came. An eviction answers every request in flight and closes the
    /// connection.
    ///
    /// A request that ran out of time or whose caller was cancelled ends
    /// alone, and the connection drops its late reply. The server drops a
    /// deferred one once the frame of `cancellation` follows it. A cancelled
    /// caller of a request that ``DeferredCancellation/isAnswered`` waits for
    /// its one reply, any other gets `CancellationError`.
    ///
    /// The connection closes with a request that names no session: request
    /// ids repeat until a session is bound, so its late reply would answer
    /// the next request. It also closes when the peer went silent, see
    /// ``ExchangeHandler``.
    func exchange(_ frame: [UInt8], timeout: Duration, cancellation: DeferredCancellation?) async throws -> RawFrame
    /// Ends the deferred requests in flight as lost, because the session that
    /// they read for ended. The committing ones go on unless `committing` is
    /// set, as the server answers them once, and so do all other requests.
    func endDeferredRequests(committing: Bool)
    func close() async
}

/// The command 108 frame that cancels a deferred request.
struct DeferredCancellation: Sendable {
    let frame: [UInt8]
    /// A committing request answers its cancellation once: with
    /// `transientNotAccepted` when nothing was stored, or with its messages
    /// when its read committed first. Any other request is not answered.
    let isAnswered: Bool
}

extension IggyConnection {
    func exchange(_ frame: [UInt8], timeout: Duration) async throws -> RawFrame {
        try await exchange(frame, timeout: timeout, cancellation: nil)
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

    private let channel: Channel
    private let handler: ExchangeHandler
    private let capacity = AsyncSemaphore(permits: TCPConnection.maxRequestsInFlight)
    let localAddress: String?
    var isOpen: Bool { handler.isOpen }

    private init(channel: Channel, handler: ExchangeHandler) {
        self.channel = channel
        self.handler = handler
        localAddress = channel.localAddress.map(Self.describe)
    }

    private static func describe(_ address: SocketAddress) -> String {
        switch address {
        case .v4(let v4): "\(v4.host):\(address.port ?? 0)"
        case .v6(let v6): "[\(v6.host)]:\(address.port ?? 0)"
        case .unixDomainSocket: address.description
        }
    }

    static func connect(to endpoint: Endpoint, tls: TLSOptions?, timeout: Duration, noDelay: Bool) async throws -> TCPConnection {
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
        let bootstrap = ClientBootstrap(group: MultiThreadedEventLoopGroup.singleton)
            .channelOption(.tcpOption(.tcp_nodelay), value: noDelayValue)
            .connectTimeout(.nanoseconds(timeout.nanosecondsClamped))
            .channelInitializer { channel in
                channel.eventLoop.makeCompletedFuture {
                    if let sslContext {
                        let serverHostname = tls?.serverName(for: endpoint)
                        let sslHandler = try NIOSSLClientHandler(context: sslContext, serverHostname: serverHostname)
                        try channel.pipeline.syncOperations.addHandler(sslHandler)
                    }
                    try channel.pipeline.syncOperations.addHandler(ByteToMessageHandler(FrameDecoder()))
                    try channel.pipeline.syncOperations.addHandler(handler)
                }
            }
        let channel: Channel
        do {
            channel = try await bootstrap.connect(host: endpoint.host, port: endpoint.port).get()
        } catch {
            throw IggyError(.cannotEstablishConnection, context: "\(endpoint): \(error)")
        }
        if sslContext != nil {
            // The handshake completes asynchronously after connect; waiting for
            // it here means a failed handshake is reported by the dial rather
            // than by the first request.
            do {
                try await handler.handshakeDone(on: channel, within: deadline - ContinuousClock.now)
            } catch {
                try? await channel.close().get()
                throw IggyError(.cannotEstablishConnection, context: "TLS handshake with \(endpoint) failed: \(error)")
            }
        }
        return TCPConnection(channel: channel, handler: handler)
    }

    func exchange(_ frame: [UInt8], timeout: Duration, cancellation: DeferredCancellation?) async throws -> RawFrame {
        let deadline = ContinuousClock.now + timeout
        if !capacity.tryAcquire(1) {
            guard try await capacity.acquire(1, deadline: deadline) else {
                throw IggyError(.notConnected, context: "\(Self.maxRequestsInFlight) requests waited on the connection for \(timeout)")
            }
        }
        defer { capacity.release(1) }
        let request = PendingRequest(frame, cancellation: cancellation)
        let channel = self.channel
        let handler = self.handler
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (caller: CheckedContinuation<RawFrame, Error>) in
                channel.eventLoop.execute {
                    handler.send(request, frame, timeout: deadline - .now, on: channel, replyTo: caller)
                }
            }
        } onCancel: {
            channel.eventLoop.execute {
                handler.cancel(request, on: channel)
            }
        }
    }

    func endDeferredRequests(committing: Bool) {
        channel.eventLoop.execute { [handler] in
            handler.endDeferredRequests(committing: committing)
        }
    }

    func close() async {
        channel.eventLoop.execute { [channel, handler] in
            handler.abort(with: IggyError(.disconnected, context: "the client closed the connection"), on: channel)
        }
        try? await channel.closeFuture.get()
    }

    /// A client dropped without a shutdown must not leave its socket open.
    deinit {
        channel.close(promise: nil)
    }
}

/// Splits the byte stream into frames: a fixed 256-byte header whose size
/// field says how many body bytes follow.
final class FrameDecoder: ByteToMessageDecoder {
    typealias InboundOut = RawFrame

    func decode(context: ChannelHandlerContext, buffer: inout ByteBuffer) throws -> DecodingState {
        guard let header = buffer.getBytes(at: buffer.readerIndex, length: VSRFrame.headerSize) else {
            return .needMoreData
        }
        // Compared as `UInt32` so a hostile size never traps a 32-bit `Int`.
        guard let size = VSRFrame.readSize(header[...]), size >= UInt32(VSRFrame.headerSize), size <= UInt32(VSRFrame.maxFrameSize) else {
            throw IggyError(.invalidCommand, context: "reply declares an invalid frame size")
        }
        guard var frame = buffer.readSlice(length: Int(size)) else {
            return .needMoreData
        }
        frame.moveReaderIndex(forwardBy: VSRFrame.headerSize)
        let body = frame.readBytes(length: frame.readableBytes) ?? []
        context.fireChannelRead(wrapInboundOut(RawFrame(header: header, body: body)))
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
    let cancellation: DeferredCancellation?
    fileprivate var caller: CheckedContinuation<RawFrame, Error>?
    fileprivate var timer: Scheduled<Void>?
    /// The place of the frame among the requests written to the connection.
    fileprivate var order: UInt64 = 0
    /// How often the connection had read before the frame was written.
    fileprivate var readsBefore: UInt64 = 0
    fileprivate var isCancelled = false
    fileprivate var isCancelledOnServer = false

    init(_ frame: [UInt8], cancellation: DeferredCancellation?) {
        id = VSRFrame.readRequestID(frame[...]) ?? 0
        hasSession = VSRFrame.readRequestSession(frame[...]).map { $0 != 0 } ?? false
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
    /// Why the connection ended, nil while it is open. Set before the callers
    /// of the lost requests resume, so they find it closed.
    private let closeError = NIOLockedValueBox<IggyError?>(nil)

    var isOpen: Bool { closeError.withLockedValue { $0 == nil } }

    /// Writes a request and arms the deadline of its reply.
    func send(_ request: PendingRequest, _ frame: [UInt8], timeout: Duration, on channel: Channel, replyTo caller: CheckedContinuation<RawFrame, Error>) {
        if request.isCancelled {
            caller.resume(throwing: CancellationError())
            return
        }
        // Nothing of a request refused here was written, so it is safe to send
        // again on another connection.
        if let cause = closeError.withLockedValue({ $0 }) {
            caller.resume(throwing: IggyError(.notConnected, context: "the connection closed before the request was written: \(cause)"))
            return
        }
        guard timeout > .zero else {
            caller.resume(throwing: IggyError(.notConnected, context: "the deadline passed before the request was written"))
            return
        }
        guard waiting[request.id] == nil else {
            // Two requests with one id could not tell their replies apart.
            caller.resume(throwing: IggyError(.invalidCommand, context: "request \(request.id) already waits for its reply on this connection"))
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
        write(frame, on: channel)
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
        if request.hasSession {
            cancelOnServer(request, on: channel)
        } else {
            abort(with: IggyError(.disconnected, context: "a request without a session ended before its reply"), on: channel)
        }
        request.end(with: .failure(error))
    }

    /// Tells the server once that nobody waits for a deferred request.
    private func cancelOnServer(_ request: PendingRequest, on channel: Channel) {
        guard let cancellation = request.cancellation, !request.isCancelledOnServer else {
            return
        }
        request.isCancelledOnServer = true
        write(cancellation.frame, on: channel)
    }

    func endDeferredRequests(committing: Bool) {
        for request in waiting.values {
            if let cancellation = request.cancellation, committing || !cancellation.isAnswered {
                waiting[request.id] = nil
                request.end(with: .failure(IggyError(.disconnected, context: "the session of the deferred request ended")))
            }
        }
    }

    private func write(_ frame: [UInt8], on channel: Channel) {
        var buffer = channel.allocator.buffer(capacity: frame.count)
        buffer.writeBytes(frame)
        channel.writeAndFlush(buffer).whenFailure { [self] error in
            abort(with: IggyError(.disconnected, context: "write failed: \(error)"), on: channel)
        }
    }

    /// Fails every request in flight and closes the channel.
    func abort(with error: IggyError, on channel: Channel) {
        markClosed(with: error, endingRequestsWith: .failure(error))
        channel.close(promise: nil)
    }

    private func markClosed(with error: IggyError, endingRequestsWith result: Result<RawFrame, any Error>) {
        closeError.withLockedValue { $0 = $0 ?? error }
        endHandshake(with: .failure(error))
        let ended = waiting.values
        waiting = [:]
        for request in ended {
            request.end(with: result)
        }
    }

    /// Waits for the TLS handshake for at most `timeout`. A peer that accepts
    /// the connection and never answers the ClientHello must not hold the
    /// dial open.
    func handshakeDone(on channel: Channel, within timeout: Duration) async throws {
        try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
            channel.eventLoop.execute { [self] in
                if handshakeComplete {
                    continuation.resume()
                } else if let cause = closeError.withLockedValue({ $0 }) {
                    continuation.resume(throwing: cause)
                } else {
                    handshake = continuation
                    handshakeDeadline = channel.eventLoop.scheduleTask(in: .nanoseconds(timeout.nanosecondsClamped)) { [self] in
                        abort(with: IggyError(.disconnected, context: "the handshake did not complete in time"), on: channel)
                    }
                }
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
        let header = frame.header[...]
        switch VSRFrame.peekCommand(header) {
        case .reply:
            let requestID = VSRFrame.readReplyRequestID(header) ?? .max
            if let request = waiting.removeValue(forKey: requestID) {
                request.end(with: .success(frame))
            } else if requestID > highestRequestID {
                // Not the late reply of a request that ended without it.
                abort(with: IggyError(.disconnected, context: "the peer answered request \(requestID), which was never sent"), on: context.channel)
            }
        case .eviction:
            // The server attaches the connection to no session any more.
            let reason = VSRFrame.readEviction(header).map { "\($0.error)" } ?? "no reason"
            markClosed(with: IggyError(.disconnected, context: "the server evicted the connection: \(reason)"), endingRequestsWith: .success(frame))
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
        markClosed(with: error, endingRequestsWith: .failure(error))
        context.fireChannelInactive()
    }
}
