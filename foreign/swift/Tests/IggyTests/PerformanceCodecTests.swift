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

import NIOCore
import NIOPosix
import Testing

@testable import Iggy

@Suite("Direct framing, buffer decoding, and pooling")
struct PerformanceCodecTests {
    @Test func directPreframedSendMatchesLegacyEncodeByteForByte() throws {
        var msg0 = try IggyMessage(payload: [], id: UInt128Value(low: 0x0102_0304_0506_0708, high: 0x1112_1314_1516_1718))
        msg0.originTimestamp = IggyTimestamp(microseconds: 1_700_000_000_000_100)
        var msg1 = try IggyMessage(
            payload: Array(repeating: 0xAB, count: 1024),
            id: UInt128Value(low: 42, high: 99),
            userHeaders: ["trace": .string("abc-123"), "attempt": .uint32(7)])
        msg1.originTimestamp = IggyTimestamp(microseconds: 1_700_000_000_000_950)
        var msg2 = try IggyMessage(
            payload: (0..<300).map { UInt8($0 & 0xFF) },
            id: UInt128Value(low: .max, high: 1),
            userHeaders: ["flag": .bool(true)])
        msg2.originTimestamp = IggyTimestamp(microseconds: 1_700_000_000_000_050)
        let messages = [msg0, msg1, msg2]
        let outgoing = messages.map {
            Batch.OutgoingMessage(
                id: $0.id, originTimestamp: $0.originTimestamp.microseconds, payload: $0.payload, userHeaders: $0.rawUserHeaders)
        }
        let cases: [(Identifier, Identifier, Partitioning)] = [
            (1, 2, .partition(3)),
            (try Identifier(named: "orders"), try Identifier(named: "events"), .partition(0)),
        ]
        let pool = SendBufferPool()
        let context = PartitionContext(incarnation: 9, ownerGeneration: 4, metadataOp: 77)
        for (streamID, topicID, partitioning) in cases {
            var sessionA = ConsensusSession(clientID: UInt128Value(low: 11, high: 22))
            try sessionA.bind(55)
            var sessionB = ConsensusSession(clientID: UInt128Value(low: 11, high: 22))
            try sessionB.bind(55)

            let legacyPayload = try Batch.encodeSend(
                streamID: streamID, topicID: topicID, partitioning: partitioning, messages: outgoing)
            let legacyFrame = try VSRFrame.encodeRequest(
                session: &sessionA, code: CommandCode.sendMessages.rawValue, payload: legacyPayload, partitionContext: context)

            let preframed = try Batch.encodeSendFrame(
                streamID: streamID, topicID: topicID, partitioning: partitioning, messages: messages, pool: pool)
            let directFrame = try VSRFrame.stampFrame(
                session: &sessionB, code: CommandCode.sendMessages.rawValue, frame: preframed, partitionContext: context)

            #expect(directFrame.bytes == legacyFrame.bytes)
            #expect(directFrame.requestID == legacyFrame.requestID)
            #expect(directFrame.session == legacyFrame.session)
            #expect(directFrame.clientID == legacyFrame.clientID)
            pool.release(directFrame.buffer)
        }
    }

    @Test func restampingPreframedBufferAcrossSessionChangeMatchesFreshEncode() throws {
        var msg = try IggyMessage(payload: [1, 2, 3, 4, 5], id: UInt128Value(low: 7, high: 8))
        msg.originTimestamp = IggyTimestamp(microseconds: 1000)
        let messages = [msg]
        let preframed = try Batch.encodeSendFrame(streamID: 1, topicID: 2, partitioning: .partition(0), messages: messages)
        var session1 = ConsensusSession(clientID: UInt128Value(low: 1, high: 2))
        try session1.bind(10)
        let first = try VSRFrame.stampFrame(
            session: &session1, code: CommandCode.sendMessages.rawValue, frame: preframed,
            partitionContext: PartitionContext(incarnation: 3, ownerGeneration: 4, metadataOp: 5))

        // Reuse the already-stamped buffer under a completely different session and context.
        var session2A = ConsensusSession(clientID: UInt128Value(low: 99, high: 100))
        try session2A.bind(20)
        var session2B = ConsensusSession(clientID: UInt128Value(low: 99, high: 100))
        try session2B.bind(20)
        let newContext = PartitionContext(incarnation: 8, ownerGeneration: 0, metadataOp: 12)

        let restamped = try VSRFrame.stampFrame(
            session: &session2A, code: CommandCode.sendMessages.rawValue, frame: first.buffer, partitionContext: newContext)
        let payload = try Batch.encodeSend(
            streamID: 1, topicID: 2, partitioning: .partition(0),
            messages: [Batch.OutgoingMessage(id: UInt128Value(low: 7, high: 8), originTimestamp: 1000, payload: [1, 2, 3, 4, 5], userHeaders: nil)])
        let fresh = try VSRFrame.encodeRequest(
            session: &session2B, code: CommandCode.sendMessages.rawValue, payload: payload, partitionContext: newContext)

        #expect(restamped.bytes == fresh.bytes)
    }

    @Test func frameDecoderReassemblesMultiChunkAndMultiFrameStream() async throws {
        let group = MultiThreadedEventLoopGroup(numberOfThreads: 1)
        defer { Task { try? await group.shutdownGracefully() } }

        let size = 300 * 1024
        let largeBody: [UInt8] = (0..<size).map { index in
            UInt8(truncatingIfNeeded: index * 13 + 7)
        }
        let smallBody: [UInt8] = [0xDE, 0xAD, 0xBE, 0xEF]

        func makeReplyFrame(requestID: UInt64, body: [UInt8]) -> [UInt8] {
            var frame = [UInt8](repeating: 0, count: VSRFrame.headerSize + body.count)
            frame.withUnsafeMutableBytes { raw in
                raw.storeBytes(of: UInt32(VSRFrame.headerSize + body.count).littleEndian, toByteOffset: VSRFrame.ReplyOffset.size, as: UInt32.self)
                raw[VSRFrame.ReplyOffset.command] = VSRFrame.Command.reply.rawValue
                raw.storeBytes(of: requestID.littleEndian, toByteOffset: VSRFrame.ReplyOffset.request, as: UInt64.self)
                raw[VSRFrame.ReplyOffset.operation] = ConsensusOperation.nonReplicated.rawValue
                raw.storeBytes(of: UInt32(0).littleEndian, toByteOffset: VSRFrame.ReplyOffset.status, as: UInt32.self)
                raw[VSRFrame.ReplyOffset.committedResult] = VSRFrame.committedResultMarker
            }
            if !body.isEmpty {
                frame.replaceSubrange(VSRFrame.headerSize..<frame.count, with: body)
            }
            return frame
        }

        final class ChunkedServerHandler: ChannelInboundHandler, @unchecked Sendable {
            typealias InboundIn = ByteBuffer
            typealias OutboundOut = ByteBuffer
            let replies: [[UInt8]]
            var index = 0
            var incoming = ByteBuffer()

            init(replies: [[UInt8]]) {
                self.replies = replies
            }

            func channelRead(context: ChannelHandlerContext, data: NIOAny) {
                var chunk = unwrapInboundIn(data)
                incoming.writeBuffer(&chunk)
                while incoming.readableBytes >= VSRFrame.headerSize {
                    let size = Int(incoming.getInteger(at: incoming.readerIndex + VSRFrame.RequestOffset.size, endianness: .little, as: UInt32.self) ?? 0)
                    guard size >= VSRFrame.headerSize, incoming.readableBytes >= size else { return }
                    incoming.moveReaderIndex(forwardBy: size)
                    guard index < replies.count else { return }
                    let reply = replies[index]
                    index += 1
                    // Send across intentionally awkward chunk sizes: 1B, 17B, 237B, 1B, 1B, 65536B...
                    let splits = [1, 17, 237, 1, 1, 64, 4096, 65536]
                    var offset = 0
                    var splitIdx = 0
                    while offset < reply.count {
                        let step = splitIdx < splits.count ? splits[splitIdx] : 65536
                        splitIdx += 1
                        let end = min(offset + step, reply.count)
                        var out = context.channel.allocator.buffer(capacity: end - offset)
                        out.writeBytes(reply[offset..<end])
                        context.writeAndFlush(wrapOutboundOut(out), promise: nil)
                        offset = end
                    }
                }
            }
        }

        let frame1 = makeReplyFrame(requestID: 1, body: smallBody)
        let frame2 = makeReplyFrame(requestID: 2, body: largeBody)
        let frame3 = makeReplyFrame(requestID: 3, body: [])

        let serverChannel = try await ServerBootstrap(group: group)
            .serverChannelOption(.socketOption(.so_reuseaddr), value: 1)
            .childChannelOption(.tcpOption(.tcp_nodelay), value: 1)
            .childChannelInitializer { channel in
                channel.eventLoop.makeCompletedFuture {
                    try channel.pipeline.syncOperations.addHandler(ChunkedServerHandler(replies: [frame1, frame2, frame3]))
                }
            }
            .bind(host: "127.0.0.1", port: 0)
            .get()
        defer { Task { try? await serverChannel.close().get() } }

        let port = try #require(serverChannel.localAddress?.port)
        let endpoint = try Endpoint(parsing: "127.0.0.1:\(port)")
        let timeout = Duration.seconds(5)
        let conn = try await TCPConnection.connect(to: endpoint, tls: nil, timeout: timeout, noDelay: true)
        defer { Task { await conn.close() } }

        var session = ConsensusSession()
        try session.bind(1)
        let bodies: [[UInt8]] = [smallBody, largeBody, []]
        for expected in bodies {
            let req = try VSRFrame.encodeRequest(session: &session, code: CommandCode.ping.rawValue, payload: [])
            let raw: RawFrame = try await conn.exchange(
                req.buffer, requestID: req.requestID, hasSession: true, isLogout: false, timeout: timeout, cancellation: nil, beforeWrite: nil)
            let decoded = try VSRFrame.decodeReply(raw)
            let bytes = decoded.getBytes(at: decoded.readerIndex, length: decoded.readableBytes) ?? []
            #expect(bytes == expected)
        }
    }

    @Test func directByteBufferFetchAndPollDecodingMatchesArraySliceDecoding() throws {
        let headers = try IggyMessage(payload: [], userHeaders: ["k": .string("value"), "n": .int64(-42)]).rawUserHeaders
        let rawMessages = [
            Batch.OutgoingMessage(
                id: UInt128Value(low: 0xDEAD_BEEF_CAFE_BABE, high: 0x0123_4567_89AB_CDEF),
                originTimestamp: 500_000,
                payload: Array("hello-direct-decode".utf8),
                userHeaders: headers),
            Batch.OutgoingMessage(
                id: UInt128Value(low: 2, high: 0),
                originTimestamp: 500_250,
                payload: [],
                userHeaders: nil),
        ]
        let sendPayload = try Batch.encodeSend(streamID: 1, topicID: 2, partitioning: .partition(0), messages: rawMessages)
        let metadataLen = Int(UInt32(littleEndianBytes: sendPayload[0..<4]))
        let batchBytes = Array(sendPayload[(4 + metadataLen)...])

        // Build a multi-section fetch reply: section table first, then record blobs.
        var writer = ByteWriter()
        writer.write(UInt32(3))
        // Section 0 header: valid batch
        writer.write(UInt32(0))
        writer.write(UInt32(0))
        writer.write(UInt64(1))
        writer.write(UInt32(2))
        writer.write(UInt64(7))
        writer.write(UInt64(3))
        writer.write(UInt64(99))
        writer.write(UInt64(2))
        writer.write(UInt32(batchBytes.count))
        // Section 1 header: error section
        writer.write(UInt32(1))
        writer.write(IggyErrorCode.notPrimary.rawValue)
        writer.write(UInt64(0))
        writer.write(UInt32(0))
        writer.write(UInt64(7))
        writer.write(UInt64(3))
        writer.write(UInt64(99))
        writer.write(UInt64(0))
        writer.write(UInt32(0))
        // Section 2 header: empty ok section
        writer.write(UInt32(2))
        writer.write(UInt32(0))
        writer.write(UInt64(5))
        writer.write(UInt32(0))
        writer.write(UInt64(7))
        writer.write(UInt64(3))
        writer.write(UInt64(99))
        writer.write(UInt64(6))
        writer.write(UInt32(0))
        // Concatenated section record blobs
        writer.write(batchBytes)

        let fetchBytes = writer.bytes
        var fetchBuf = ByteBufferAllocator().buffer(capacity: fetchBytes.count)
        fetchBuf.writeBytes(fetchBytes)

        let fromSlice = try Responses.fetchSections(fetchBytes[...])
        let fromBuffer = try Responses.fetchSections(fetchBuf)
        #expect(fromBuffer.count == fromSlice.count)
        for index in fromSlice.indices {
            #expect(fromBuffer[index].partitionID == fromSlice[index].partitionID)
            #expect(fromBuffer[index].status == fromSlice[index].status)
            #expect(fromBuffer[index].currentOffset == fromSlice[index].currentOffset)
            #expect(fromBuffer[index].messagesCount == fromSlice[index].messagesCount)
            #expect(fromBuffer[index].context == fromSlice[index].context)
            #expect(fromBuffer[index].nextOffset == fromSlice[index].nextOffset)
            #expect(fromBuffer[index].records == fromSlice[index].records)
        }
        let decodedFromBuf = try fromBuffer[0].decode()
        let decodedFromSlice = try fromSlice[0].decode()
        #expect(decodedFromBuf == decodedFromSlice)
        #expect(decodedFromBuf.messages.count == 2)
        #expect(decodedFromBuf.messages[0].id == rawMessages[0].id)
        let expectedHeader = try HeaderValue.string("value")
        #expect(decodedFromBuf.messages[0].userHeaders?["k"] == expectedHeader)

        // Checksum-verified decode via ByteBuffer matches ArraySlice.
        var batchBuf = ByteBufferAllocator().buffer(capacity: batchBytes.count)
        batchBuf.writeBytes(batchBytes)
        let verifiedBuf = try Batch.decodeMessages(batchBuf, expectedCount: 2, verifyChecksums: true)
        let verifiedSlice = try Batch.decodeMessages(batchBytes[...], expectedCount: 2, verifyChecksums: true)
        #expect(verifiedBuf == verifiedSlice)

        // Mutating `.records` on a buffer-backed section must invalidate `recordsBuffer`.
        var mutated = fromBuffer[0]
        mutated.records = []
        mutated.messagesCount = 0
        #expect(try mutated.decode().messages.isEmpty)

        // Direct ByteBuffer poll decoding matches ArraySlice decoding.
        var pollWriter = ByteWriter()
        pollWriter.write(UInt32(0))
        pollWriter.write(UInt64(1))
        pollWriter.write(UInt32(2))
        pollWriter.write(UInt64(7))
        pollWriter.write(UInt64(3))
        pollWriter.write(UInt64(99))
        pollWriter.write(batchBytes)
        var pollBuf = ByteBufferAllocator().buffer(capacity: pollWriter.bytes.count)
        pollBuf.writeBytes(pollWriter.bytes)
        let polledFromBuf = try Responses.polledMessages(pollBuf, verifyChecksums: true)
        let polledFromSlice = try Responses.polledMessages(pollWriter.bytes[...], verifyChecksums: true)
        #expect(polledFromBuf == polledFromSlice)

        // Prefix salvage on truncated batch matches across ByteBuffer and ArraySlice.
        let truncated = Array(batchBytes.dropLast(5))
        var truncBuf = ByteBufferAllocator().buffer(capacity: truncated.count)
        truncBuf.writeBytes(truncated)
        #expect(Batch.decodePrefixMessages(truncBuf) == Batch.decodePrefixMessages(truncated[...]))
        #expect(Batch.decodePrefixMessages(truncBuf).count == 1)
    }

    @Test func messageIDGeneratorMintsUniqueNonZeroIDsConcurrentlyAndPreservesExplicitIDs() async throws {
        var sequential: Set<UInt128Value> = []
        sequential.reserveCapacity(10_000)
        for _ in 0..<10_000 {
            let id = MessageIDGenerator.next()
            #expect(!id.isZero)
            #expect(sequential.insert(id).inserted)
        }

        let explicit = UInt128Value(low: 12345, high: 67890)
        var messages = [
            try IggyMessage(payload: [1], id: explicit),
            try IggyMessage(payload: [2], id: .zero),
            try IggyMessage(payload: [3], id: .zero),
        ]
        MessageIDGenerator.fillZeroIDs(in: &messages)
        #expect(messages[0].id == explicit)
        #expect(!messages[1].id.isZero)
        #expect(!messages[2].id.isZero)
        #expect(messages[1].id != messages[2].id)

        let taskCount = 8
        let perTask = 2_000
        let all = await withTaskGroup(of: [UInt128Value].self) { group in
            for _ in 0..<taskCount {
                group.addTask {
                    var batch = (0..<perTask).map { _ in try! IggyMessage(payload: [], id: .zero) }
                    MessageIDGenerator.fillZeroIDs(in: &batch)
                    return batch.map(\.id)
                }
            }
            var merged: Set<UInt128Value> = []
            merged.reserveCapacity(taskCount * perTask)
            for await ids in group {
                for id in ids {
                    #expect(!id.isZero)
                    #expect(merged.insert(id).inserted)
                }
            }
            return merged
        }
        #expect(all.count == taskCount * perTask)
    }

    @Test func sendBufferPoolReusesWarmBuffersWithinBoundsAndClears() {
        let pool = SendBufferPool()

        // Below minimum capacity is not retained.
        let tiny = ByteBufferAllocator().buffer(capacity: 512)
        pool.release(tiny)

        // Above maximum capacity is not retained.
        let huge = ByteBufferAllocator().buffer(capacity: SendBufferPool.maxBufferCapacity + 1024)
        pool.release(huge)

        // Normal buffer is retained and reused with its existing capacity once
        // the caller transfers ownership back to the pool.
        let warmCap: Int
        do {
            var warm = pool.acquire(minimumCapacity: 64 * 1024)
            warmCap = warm.capacity
            warm.writeBytes([1, 2, 3, 4])
            pool.release(warm)
        }

        let reused = pool.acquire(minimumCapacity: 32 * 1024)
        #expect(reused.readableBytes == 0)
        #expect(reused.capacity >= warmCap)

        // Bound check: releasing more than maxBuffers does not fail and clear() drops them.
        for _ in 0..<(SendBufferPool.maxBuffers + 4) {
            pool.release(ByteBufferAllocator().buffer(capacity: 8192))
        }
        pool.clear()
        let fresh = pool.acquire(minimumCapacity: 8192)
        #expect(fresh.readableBytes == 0)
    }

    @Test func retryingSendUsesFrozenBatchBytesAfterTransientRefusal() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }

        let address = server.address
        let seenPayloads = Locked<[[UInt8]]>([])
        await server.respond { request in
            if request.operation == .sendMessages {
                let attempt = seenPayloads.withLock { list -> Int in
                    list.append(request.payload)
                    return list.count
                }
                if attempt == 1 {
                    return .status(IggyErrorCode.transientNotAccepted.rawValue)
                }
                return .ok([])
            }
            return FakeVSRServer.defaultReply(request, address: address)
        }

        var config = ClientConfiguration(address: server.address)
        config.autoLogin = .usernamePassword(username: "iggy", password: "iggy")
        let client = IggyClient(configuration: config)
        try await client.connect()
        defer { Task { await client.shutdown() } }

        var messages = [
            try IggyMessage(payload: Array("payload-one".utf8)),
            try IggyMessage(payload: Array("payload-two".utf8)),
        ]
        _ = try await client.sendMessages(streamID: 1, topicID: 2, partitioning: .partition(0), messages: &messages)
        #expect(!messages[0].id.isZero)
        #expect(!messages[1].id.isZero)

        let captured = seenPayloads.withLock { $0 }
        #expect(captured.count == 2)
        #expect(captured[0] == captured[1])
    }
}
