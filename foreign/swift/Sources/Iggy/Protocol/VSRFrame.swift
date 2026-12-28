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

/// The consensus wire framing the SDK speaks over TCP: every frame in both
/// directions is a fixed 256-byte header followed by the body, with no outer
/// length prefix. A port of `core/binary_protocol/src/consensus/header.rs`.
///
/// Fields are addressed by byte offset because the header leads with
/// unaligned 128-bit values.
enum VSRFrame {
    /// Length of every consensus frame header, both directions.
    static let headerSize = 256
    /// Upper bound on a frame the client is willing to read; a corrupt size
    /// field must not turn into a multi-gigabyte allocation.
    static let maxFrameSize = 1 << 30
    /// The largest request frame the server reads, its default
    /// `max_message_size`; it drops the connection on a larger one.
    static let maxRequestSize = 64 * 1024 * 1024

    /// Request header field offsets the client writes.
    enum RequestOffset {
        static let size = 48
        static let command = 60
        static let client = 128
        static let requestChecksum = 144
        static let request = 168
        static let operation = 176
        static let session = 184
        static let reserved = 196
        static let partitionIncarnation = 200
        static let ownerGeneration = 208
        static let minimumMetadataOp = 216
    }

    /// Reply header field offsets the client reads.
    enum ReplyOffset {
        static let size = 48
        static let command = 60
        static let commit = 184
        static let request = 200
        static let operation = 208
        static let status = 216
        static let committedResult = 220
    }

    /// The byte at ``ReplyOffset/committedResult`` that proves a final
    /// committed result, `ReplyHeader::COMMITTED_RESULT` in Rust.
    static let committedResultMarker: UInt8 = 1

    /// Eviction header field offsets the client reads.
    enum EvictionOffset {
        static let serverProtocolVersion = 144
        static let serverProtocolVersionMin = 148
        static let reason = 255
    }

    /// Frame discriminant, at the same offset in every consensus header.
    enum Command: UInt8 {
        case request = 5
        case reply = 8
        case eviction = 13
    }

    /// Terminal reason carried by an eviction frame. Pinned wire values.
    enum EvictionReason: UInt8 {
        case reserved = 0
        case noSession = 1
        case clientReleaseTooLow = 2
        case clientReleaseTooHigh = 3
        case invalidRequestOperation = 4
        case invalidRequestBody = 5
        case invalidRequestBodySize = 6
        case sessionTooLow = 7
        case sessionReleaseMismatch = 8
        case invalidCredentials = 9
        case invalidToken = 10
        case userInactive = 11
        case sessionError = 12
        case staleClient = 13
        case incompatibleProtocol = 14
        case malformedLogin = 15
    }

    /// A request frame ready for the wire, plus the id it was stamped with.
    struct EncodedRequest {
        private(set) var bytes: [UInt8]
        private(set) var requestID: UInt64
        let operation: ConsensusOperation
        /// The session the frame was stamped under, which decides whether it
        /// can be replayed as it is after a reconnect.
        private(set) var clientID: UInt128Value
        private(set) var session: UInt64
        /// Set when the server refused the frame and stored nothing. The frame
        /// takes new ids before it goes out again.
        var needsRestamp = false

        /// Stamps this frame afresh under `session`, as ``VSRFrame/encodeRequest(session:code:payload:partitionContext:)``
        /// stamps a new one, and keeps its body and partition context. The
        /// header is rewritten in place, so a request that holds the only
        /// reference to its bytes copies nothing.
        mutating func restamp(session: inout ConsensusSession) throws {
            let identity = try VSRFrame.identity(of: operation, session: &session)
            bytes.withUnsafeMutableBytes { buffer in
                VSRFrame.write(identity, clientID: session.clientID, into: buffer)
            }
            requestID = identity.requestID
            clientID = session.clientID
            self.session = identity.session
            needsRestamp = false
        }

        /// A cancellation for a deferred poll or fetch, as
        /// `RequestHeader::deferred_cancellation` in Rust: the header of this
        /// request with command 108, no body and no partition context. It
        /// must follow the request on the same connection, so the server sees
        /// the request queued or admitted when the cancellation arrives. Nil
        /// for any other request.
        var deferredCancellation: [UInt8]? {
            let code = UInt32(littleEndianBytes: bytes[RequestOffset.reserved..<RequestOffset.reserved + 4])
            guard operation == .nonReplicated, CommandCode.isDeferred(code) else {
                return nil
            }
            var frame = Array(bytes[..<VSRFrame.headerSize])
            frame.withUnsafeMutableBytes { buffer in
                buffer.storeBytes(of: UInt32(VSRFrame.headerSize).littleEndian, toByteOffset: RequestOffset.size, as: UInt32.self)
                buffer.storeBytes(of: CommandCode.cancelDeferredRequest.rawValue.littleEndian, toByteOffset: RequestOffset.reserved, as: UInt32.self)
            }
            let context = RequestOffset.partitionIncarnation..<RequestOffset.minimumMetadataOp + 8
            frame.replaceSubrange(context, with: repeatElement(0, count: context.count))
            return frame
        }
    }

    /// Builds the complete request frame for a command code and its encoded
    /// payload, deriving sequencing from the command code and the session.
    ///
    /// Metadata and session requests carry a random identifier retained in
    /// the encoded frame across retries. Partition and non-replicated
    /// operations leave it zero.
    ///
    /// `partitionContext` is the context captured with the partition the
    /// request targets. The server fences a send or an offset change on it, so
    /// a request for a partition past its first incarnation must carry it.
    static func encodeRequest(
        session: inout ConsensusSession, code: UInt32, payload: [UInt8], partitionContext: PartitionContext = .empty
    ) throws -> EncodedRequest {
        let totalSize = headerSize + payload.count
        guard totalSize <= UInt32.max else {
            throw IggyError(.invalidConfiguration, context: "request of \(totalSize) bytes exceeds the frame size limit")
        }
        let operation = ConsensusOperation.forCode(code)
        let identity = try identity(of: operation, session: &session)

        var frame = [UInt8]()
        frame.reserveCapacity(totalSize)
        frame.append(contentsOf: repeatElement(0, count: headerSize))
        frame.withUnsafeMutableBytes { buffer in
            buffer.storeBytes(of: UInt32(totalSize).littleEndian, toByteOffset: RequestOffset.size, as: UInt32.self)
            buffer[RequestOffset.command] = Command.request.rawValue
            write(identity, clientID: session.clientID, into: buffer)
            buffer[RequestOffset.operation] = operation.rawValue
            if operation == .nonReplicated {
                buffer.storeBytes(of: code.littleEndian, toByteOffset: RequestOffset.reserved, as: UInt32.self)
            }
            buffer.storeBytes(of: partitionContext.incarnation.littleEndian, toByteOffset: RequestOffset.partitionIncarnation, as: UInt64.self)
            buffer.storeBytes(of: partitionContext.ownerGeneration.littleEndian, toByteOffset: RequestOffset.ownerGeneration, as: UInt64.self)
            buffer.storeBytes(of: partitionContext.metadataOp.littleEndian, toByteOffset: RequestOffset.minimumMetadataOp, as: UInt64.self)
        }
        frame.append(contentsOf: payload)
        return EncodedRequest(
            bytes: frame, requestID: identity.requestID, operation: operation, clientID: session.clientID, session: identity.session)
    }

    /// The ids that sequence one request of `operation` in `session`.
    private struct Identity {
        let requestID: UInt64
        let session: UInt64
        let requestIdentifier: UInt128Value
    }

    /// Takes the next ids for a request of `operation`. Metadata and session
    /// requests carry a random identifier, which partition and non-replicated
    /// requests leave zero.
    private static func identity(of operation: ConsensusOperation, session: inout ConsensusSession) throws -> Identity {
        let requestID: UInt64
        let sessionID: UInt64
        switch operation {
        case .register:
            requestID = ConsensusSession.registerRequestID
            sessionID = 0
        case .nonReplicated:
            requestID = session.isBound ? try session.nextRequestID() : session.currentRequestID
            sessionID = session.session ?? 0
        default:
            guard let bound = session.session else {
                throw IggyError(.unauthenticated)
            }
            sessionID = bound
            requestID = try session.nextRequestID()
        }
        let requestIdentifier: UInt128Value =
            if operation.isPartition || operation == .nonReplicated {
                .zero
            } else if operation == .register {
                session.registerRequestIdentifier
            } else {
                .random()
            }
        return Identity(requestID: requestID, session: sessionID, requestIdentifier: requestIdentifier)
    }

    private static func write(_ identity: Identity, clientID: UInt128Value, into buffer: UnsafeMutableRawBufferPointer) {
        buffer.storeBytes(of: clientID.low.littleEndian, toByteOffset: RequestOffset.client, as: UInt64.self)
        buffer.storeBytes(of: clientID.high.littleEndian, toByteOffset: RequestOffset.client + 8, as: UInt64.self)
        buffer.storeBytes(
            of: identity.requestIdentifier.low.littleEndian, toByteOffset: RequestOffset.requestChecksum, as: UInt64.self)
        buffer.storeBytes(
            of: identity.requestIdentifier.high.littleEndian, toByteOffset: RequestOffset.requestChecksum + 8, as: UInt64.self)
        buffer.storeBytes(of: identity.requestID.littleEndian, toByteOffset: RequestOffset.request, as: UInt64.self)
        buffer.storeBytes(of: identity.session.littleEndian, toByteOffset: RequestOffset.session, as: UInt64.self)
    }

    /// Reads the total frame length, header included, from any consensus
    /// header. Returns nil when the buffer is too short.
    static func readSize(_ header: ArraySlice<UInt8>) -> UInt32? {
        guard header.count >= ReplyOffset.size + 4 else {
            return nil
        }
        let start = header.startIndex + ReplyOffset.size
        return UInt32(littleEndianBytes: header[start..<start + 4])
    }

    /// The accessors below return nil for a buffer shorter than a full
    /// header rather than indexing past it, like ``readSize(_:)``.
    static func peekCommand(_ header: ArraySlice<UInt8>) -> Command? {
        guard header.count > ReplyOffset.command else {
            return nil
        }
        return Command(rawValue: header[header.startIndex + ReplyOffset.command])
    }

    static func readRequestID(_ header: ArraySlice<UInt8>) -> UInt64? {
        guard header.count >= RequestOffset.request + 8 else {
            return nil
        }
        let start = header.startIndex + RequestOffset.request
        return UInt64(littleEndianBytes: header[start..<start + 8])
    }

    static func readRequestSession(_ header: ArraySlice<UInt8>) -> UInt64? {
        guard header.count >= RequestOffset.session + 8 else {
            return nil
        }
        let start = header.startIndex + RequestOffset.session
        return UInt64(littleEndianBytes: header[start..<start + 8])
    }

    static func readRequestOperation(_ header: ArraySlice<UInt8>) -> ConsensusOperation? {
        guard header.count > RequestOffset.operation else {
            return nil
        }
        return ConsensusOperation(rawValue: header[header.startIndex + RequestOffset.operation])
    }

    static func readReplyRequestID(_ header: ArraySlice<UInt8>) -> UInt64? {
        guard header.count >= ReplyOffset.request + 8 else {
            return nil
        }
        let start = header.startIndex + ReplyOffset.request
        return UInt64(littleEndianBytes: header[start..<start + 8])
    }

    static func readReplyCommit(_ header: ArraySlice<UInt8>) -> UInt64? {
        guard header.count >= ReplyOffset.commit + 8 else {
            return nil
        }
        let start = header.startIndex + ReplyOffset.commit
        return UInt64(littleEndianBytes: header[start..<start + 8])
    }

    static func readReplyStatus(_ header: ArraySlice<UInt8>) -> UInt32? {
        guard header.count >= ReplyOffset.status + 4 else {
            return nil
        }
        let start = header.startIndex + ReplyOffset.status
        return UInt32(littleEndianBytes: header[start..<start + 4])
    }

    static func readReplyOperation(_ header: ArraySlice<UInt8>) -> ConsensusOperation? {
        guard header.count > ReplyOffset.operation else {
            return nil
        }
        return ConsensusOperation(rawValue: header[header.startIndex + ReplyOffset.operation])
    }

    /// Proof of a final committed result, independent of whether its body
    /// reports success or a business rejection. Validate the frame and its
    /// request identity before relying on this marker for recovery.
    static func hasCommittedResult(_ header: ArraySlice<UInt8>) -> Bool {
        header.count == headerSize && peekCommand(header) == .reply
            && readReplyStatus(header) == 0
            && header[header.startIndex + ReplyOffset.committedResult] == committedResultMarker
    }

    /// The decoded fields of an eviction frame.
    struct Eviction {
        let reason: EvictionReason?
        let rawReason: UInt8
        let serverProtocolVersion: UInt32
        let serverProtocolVersionMin: UInt32

        /// Maps the eviction to the typed error the Rust SDK raises for it.
        var error: IggyError {
            switch reason {
            case .invalidCredentials:
                return IggyError(.invalidCredentials)
            case .invalidToken:
                return IggyError(.invalidPersonalAccessToken)
            case .noSession, .sessionTooLow, .sessionReleaseMismatch, .userInactive, .sessionError:
                return IggyError(.unauthenticated)
            case .staleClient:
                return IggyError(.staleClient)
            case .incompatibleProtocol:
                if serverProtocolVersionMin == 0 || serverProtocolVersion < serverProtocolVersionMin {
                    return IggyError(.unauthenticated)
                }
                let client = ProtocolVersion.current
                let min = ProtocolVersion(packed: serverProtocolVersionMin)
                let max = ProtocolVersion(packed: serverProtocolVersion)
                return IggyError(
                    .incompatibleProtocolVersion,
                    context: "client \(client), server accepts [\(min), \(max)]")
            case .malformedLogin:
                return IggyError(.invalidFormat)
            default:
                // An unknown reason must not map to a reconnectable error, or a
                // newer server's new reason drives a disconnect and re-login loop.
                return IggyError(.invalidCommand, context: "evicted with reason \(rawReason)")
            }
        }
    }

    static func readEviction(_ header: ArraySlice<UInt8>) -> Eviction? {
        guard header.count >= headerSize else {
            return nil
        }
        let start = header.startIndex
        let rawReason = header[start + EvictionOffset.reason]
        let version = UInt32(littleEndianBytes: header[start + EvictionOffset.serverProtocolVersion..<start + EvictionOffset.serverProtocolVersion + 4])
        let versionMin = UInt32(
            littleEndianBytes: header[start + EvictionOffset.serverProtocolVersionMin..<start + EvictionOffset.serverProtocolVersionMin + 4])
        return Eviction(reason: EvictionReason(rawValue: rawReason), rawReason: rawReason, serverProtocolVersion: version, serverProtocolVersionMin: versionMin)
    }

    /// Turns one complete consensus frame into its reply body. The order is
    /// fixed: frame discriminant, declared size, pre-commit denial status
    /// before any body read, then the committed result section.
    static func decodeReply(header: ArraySlice<UInt8>, body: ArraySlice<UInt8>) throws -> ArraySlice<UInt8> {
        guard header.count == headerSize, let eviction = readEviction(header) else {
            throw IggyError(.invalidCommand, context: "reply header is \(header.count) bytes, expected \(headerSize)")
        }
        switch peekCommand(header) {
        case .eviction:
            throw eviction.error
        case .reply:
            break
        default:
            throw IggyError(.invalidCommand, context: "unexpected frame command")
        }
        // Compared as `UInt32` so a hostile size never traps a 32-bit `Int`.
        guard let size = readSize(header), size >= UInt32(headerSize), size <= UInt32(maxFrameSize) else {
            throw IggyError(.invalidCommand, context: "reply declares an invalid frame size")
        }
        let expected = Int(size) - headerSize
        guard body.count >= expected else {
            throw IggyError(.invalidCommand, context: "reply body is shorter than declared")
        }
        if let status = readReplyStatus(header), status != 0 {
            throw IggyError(wireCode: status)
        }
        guard let operation = readReplyOperation(header) else {
            throw IggyError(.invalidCommand, context: "reply carries an unknown operation")
        }
        // A send the server classified as a duplicate of an earlier request is
        // answered with an empty status-0 body: the batch is already in the
        // log, so it reads as a success with no confirmations to report.
        return try splitMetadataResult(operation: operation, body: body.prefix(expected))
    }

    /// Strips the committed result section leading a result-framed reply body:
    /// `[count: u32]` then `count` x `{index: u32, result: u32}`. Success is
    /// count 0 followed by the payload; a committed rejection carries one
    /// entry and no payload. A register reply is result-framed too, except a
    /// terminal register failure ships an empty body, which passes through so
    /// the typed decode fails.
    static func splitMetadataResult(operation: ConsensusOperation, body: ArraySlice<UInt8>) throws -> ArraySlice<UInt8> {
        let framed = operation.isResultFramed || (operation == .register && !body.isEmpty)
        guard framed else {
            return body
        }
        guard body.count >= 4 else {
            throw IggyError(.invalidCommand, context: "result section is truncated")
        }
        let start = body.startIndex
        let count = UInt32(littleEndianBytes: body[start..<start + 4])
        // Bounded before the multiplication so a hostile count cannot overflow.
        guard count <= (body.count - 4) / 8 else {
            throw IggyError(.invalidCommand, context: "result section claims more entries than the body holds")
        }
        let sectionLength = 4 + Int(count) * 8
        if count > 0 {
            let code = UInt32(littleEndianBytes: body[start + 8..<start + 12])
            if code != 0 {
                throw IggyError(wireCode: code)
            }
        }
        return body[(start + sectionLength)...]
    }
}
