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

/// The message batch: the one layout a send body, the replicated prepare,
/// the persisted segment record, and the poll reply all share. A port of
/// `core/binary_protocol/src/batch.rs`.
///
/// ```text
/// [batch header: 256 bytes][blob: message frames]
/// frame = [header: 48 bytes][payload][user_headers]
/// ```
enum Batch {
    static let headerSize = 256
    static let messageHeaderSize = 48
    static let checksumOffset = 40
    static let messageCountOffset = 48
    /// A flags byte, then the producer fields. See `BATCH_PRODUCER_OFFSET`.
    static let producerOffset = 52
    static let reservedOffset = 72
    /// A message's timestamp delta is a `u32` of microseconds, so one batch
    /// spans at most about 71 minutes of producer clock.
    static let maxTimestampDelta = UInt64(UInt32.max)

    /// The idempotent producer that wrote a batch. Mirrors
    /// `BatchProducer` in `core/binary_protocol/src/batch.rs`.
    struct Producer: Equatable {
        var producerID: UInt64
        var epoch: UInt16
        var baseSequence: UInt32
    }

    struct Header: Equatable {
        var partitionID: UInt64
        var baseOffset: UInt64
        var baseTimestamp: UInt64
        var originTimestamp: UInt64
        /// Total batch size: header plus blob.
        var batchLength: UInt64
        var batchChecksum: UInt64
        var messageCount: UInt32
        /// Set only for a batch of an idempotent producer.
        var producer: Producer? = nil

        static func decode(_ bytes: ArraySlice<UInt8>) throws -> Header {
            try bytes.withUnsafeBytes { try decode($0, offset: 0) }
        }

        @inline(__always)
        static func decode(_ raw: UnsafeRawBufferPointer, offset start: Int) throws -> Header {
            let available = raw.count - start
            guard available >= Batch.headerSize else {
                throw WireError.truncated(offset: 0, need: Batch.headerSize, have: available)
            }
            let batchLength = raw.loadLittleEndianUInt64(at: start + 32)
            guard batchLength >= Batch.headerSize, batchLength <= UInt64(Int.max) else {
                throw WireError.validation("batch length must cover the batch header")
            }
            // Every encoder zeroes the reserved region (184 bytes = 23 u64 words);
            // admitting nonzero bytes would let unchecksummed data ride the header.
            var reservedNonZero: UInt64 = 0
            var offset = start + Batch.reservedOffset
            let reservedEnd = start + Batch.headerSize
            while offset < reservedEnd {
                reservedNonZero |= raw.loadUnaligned(fromByteOffset: offset, as: UInt64.self)
                offset += 8
            }
            guard reservedNonZero == 0 else {
                throw WireError.validation("batch header reserved bytes must be zero")
            }
            return Header(
                partitionID: raw.loadLittleEndianUInt64(at: start),
                baseOffset: raw.loadLittleEndianUInt64(at: start + 8),
                baseTimestamp: raw.loadLittleEndianUInt64(at: start + 16),
                originTimestamp: raw.loadLittleEndianUInt64(at: start + 24),
                batchLength: batchLength,
                batchChecksum: raw.loadLittleEndianUInt64(at: start + Batch.checksumOffset),
                messageCount: raw.loadLittleEndianUInt32(at: start + Batch.messageCountOffset),
                producer: try decodeProducer(raw, offset: start))
        }

        /// The producer section of a header that `decode` already bounds-checked.
        @inline(__always)
        private static func decodeProducer(_ raw: UnsafeRawBufferPointer, offset headerStart: Int) throws -> Producer? {
            let start = headerStart + Batch.producerOffset
            let malformed = WireError.validation("batch header producer section is malformed")
            switch raw[start] {
            case 0:
                // 20-byte producer section: check bytes 0..<16 and 12..<20 via unaligned u64 loads.
                let z =
                    raw.loadUnaligned(fromByteOffset: start, as: UInt64.self)
                    | raw.loadUnaligned(fromByteOffset: start + 8, as: UInt64.self)
                    | raw.loadUnaligned(fromByteOffset: start + 12, as: UInt64.self)
                guard z == 0 else { throw malformed }
                return nil
            case 1:
                guard raw[start + 1] == 0, raw[start + 2] == 0, raw[start + 3] == 0,
                    raw[start + 14] == 0, raw[start + 15] == 0
                else { throw malformed }
                let producer = Producer(
                    producerID: raw.loadLittleEndianUInt64(at: start + 4),
                    epoch: UInt16(littleEndian: raw.loadUnaligned(fromByteOffset: start + 12, as: UInt16.self)),
                    baseSequence: raw.loadLittleEndianUInt32(at: start + 16))
                guard producer.producerID <= UInt64(Int64.max),
                    producer.epoch <= UInt16(Int16.max),
                    producer.baseSequence <= UInt32(Int32.max)
                else { throw malformed }
                return producer
            default:
                throw malformed
            }
        }

        func encode() -> [UInt8] {
            var writer = ByteWriter(capacity: Batch.headerSize)
            writer.write(partitionID)
            writer.write(baseOffset)
            writer.write(baseTimestamp)
            writer.write(originTimestamp)
            writer.write(batchLength)
            writer.write(batchChecksum)
            writer.write(messageCount)
            if let producer {
                writer.write(UInt8(1))
                writer.writeZeros(3)
                writer.write(producer.producerID)
                writer.write(producer.epoch)
                writer.writeZeros(2)
                writer.write(producer.baseSequence)
            } else {
                writer.writeZeros(Batch.reservedOffset - Batch.producerOffset)
            }
            writer.writeZeros(Batch.headerSize - Batch.reservedOffset)
            return writer.bytes
        }

        /// The bytes the batch checksum covers ahead of the frame checksums.
        fileprivate func checksumPrefix() -> [UInt8] {
            var writer = ByteWriter(capacity: 44)
            writer.write(partitionID)
            writer.write(baseOffset)
            writer.write(baseTimestamp)
            writer.write(originTimestamp)
            writer.write(batchLength)
            writer.write(messageCount)
            // Hashed only when present, as the Rust checksum does.
            if let producer {
                writer.write(UInt8(1))
                writer.write(producer.producerID)
                writer.write(producer.epoch)
                writer.write(producer.baseSequence)
            }
            return writer.bytes
        }
    }

    struct MessageHeader: Equatable {
        var checksum: UInt64
        var id: UInt128Value
        var offsetDelta: UInt32
        var timestampDelta: UInt32
        var userHeadersLength: UInt32
        var payloadLength: UInt32

        static func decode(_ bytes: ArraySlice<UInt8>) throws -> MessageHeader {
            try bytes.withUnsafeBytes { try decode($0, offset: 0, limit: $0.count) }
        }

        @inline(__always)
        static func decode(_ raw: UnsafeRawBufferPointer, offset start: Int, limit end: Int) throws -> MessageHeader {
            let available = end - start
            guard available >= Batch.messageHeaderSize else {
                throw WireError.truncated(offset: 0, need: Batch.messageHeaderSize, have: available)
            }
            guard raw.loadUnaligned(fromByteOffset: start + 40, as: UInt64.self) == 0 else {
                throw WireError.validation("message frame reserved bytes must be zero")
            }
            return MessageHeader(
                checksum: raw.loadLittleEndianUInt64(at: start),
                id: UInt128Value(low: raw.loadLittleEndianUInt64(at: start + 8), high: raw.loadLittleEndianUInt64(at: start + 16)),
                offsetDelta: raw.loadLittleEndianUInt32(at: start + 24),
                timestampDelta: raw.loadLittleEndianUInt32(at: start + 28),
                userHeadersLength: raw.loadLittleEndianUInt32(at: start + 32),
                payloadLength: raw.loadLittleEndianUInt32(at: start + 36))
        }
    }

    /// Batch checksum: XXH3-64 over the six header meta fields followed by
    /// every frame's stored 8-byte checksum field in message order. Bodies are
    /// bound transitively through the frame checksums.
    static func checksum(header: Header, frameChecksums: [UInt8]) -> UInt64 {
        XXH3.hash64(header.checksumPrefix() + frameChecksums)
    }

    /// A message prepared for the wire.
    struct OutgoingMessage {
        var id: UInt128Value
        var originTimestamp: UInt64
        var payload: [UInt8]
        var userHeaders: [UInt8]?
    }

    /// Encodes the complete VSR request frame for a send request into one
    /// pre-sized `ByteBuffer` with a zeroed 256-byte leading VSR header slot,
    /// so `ClientCore` can stamp the VSR header in place without copying the
    /// batch payload and SwiftNIO writes the buffer directly to the socket.
    static func encodeSendFrame(
        streamID: Identifier, topicID: Identifier, partitioning: Partitioning, messages: [IggyMessage],
        pool: SendBufferPool? = nil
    ) throws -> ByteBuffer {
        let metrics = try sendMetrics(streamID: streamID, topicID: topicID, partitioning: partitioning, messages: messages)
        return try encodeSendFrame(
            streamID: streamID, topicID: topicID, partitioning: partitioning, messages: messages,
            payloadSize: metrics.size, originTimestamp: metrics.originTimestamp, pool: pool)
    }

    static func encodeSendFrame(
        streamID: Identifier, topicID: Identifier, partitioning: Partitioning, messages: [IggyMessage],
        payloadSize: Int, originTimestamp: UInt64, pool: SendBufferPool? = nil
    ) throws -> ByteBuffer {
        let totalSize = VSRFrame.headerSize + payloadSize
        guard totalSize <= UInt32.max else {
            throw IggyError(.invalidConfiguration, context: "request of \(totalSize) bytes exceeds the frame size limit")
        }
        var buffer = pool?.acquire(minimumCapacity: totalSize) ?? ByteBufferAllocator().buffer(capacity: totalSize)
        try buffer.writeWithUnsafeMutableBytes(minimumWritableBytes: totalSize) { dest in
            guard let base = dest.baseAddress else {
                return 0
            }
            // Zero the leading 256-byte VSR header slot in place.
            base.initializeMemory(as: UInt8.self, repeating: 0, count: VSRFrame.headerSize)
            try writeSendBody(
                into: base.advanced(by: VSRFrame.headerSize),
                streamID: streamID, topicID: topicID, partitioning: partitioning,
                messages: messages, originTimestamp: originTimestamp)
            return totalSize
        }
        return buffer
    }

    /// Encodes the body of a send request:
    /// `[metadata_len:u32][stream][topic][partitioning][count:u32][batch]`.
    static func encodeSend(streamID: Identifier, topicID: Identifier, partitioning: Partitioning, messages: [OutgoingMessage]) throws -> [UInt8] {
        let size = try sendSize(streamID: streamID, topicID: topicID, partitioning: partitioning, messages: messages)
        let originTimestamp = messages.lazy.map(\.originTimestamp).min() ?? 0
        return try [UInt8](unsafeUninitializedCapacity: size) { dest, initializedCount in
            guard let base = dest.baseAddress else {
                initializedCount = 0
                return
            }
            let raw = UnsafeMutableRawPointer(base)
            try writeSendBody(
                into: raw, streamID: streamID, topicID: topicID, partitioning: partitioning,
                count: messages.count, originTimestamp: originTimestamp
            ) { index in
                let msg = messages[index]
                return (msg.id, msg.originTimestamp, msg.payload, msg.userHeaders)
            }
            initializedCount = size
        }
    }

    private static func writeSendBody(
        into base: UnsafeMutableRawPointer, streamID: Identifier, topicID: Identifier, partitioning: Partitioning,
        messages: [IggyMessage], originTimestamp: UInt64
    ) throws {
        try writeSendBody(
            into: base, streamID: streamID, topicID: topicID, partitioning: partitioning,
            count: messages.count, originTimestamp: originTimestamp
        ) { index in
            let msg = messages[index]
            return (msg.id, msg.originTimestamp.microseconds, msg.payload, msg.rawUserHeaders)
        }
    }

    private static func writeSendBody(
        into base: UnsafeMutableRawPointer, streamID: Identifier, topicID: Identifier, partitioning: Partitioning,
        count: Int, originTimestamp: UInt64,
        messageAt: (Int) -> (id: UInt128Value, originTimestamp: UInt64, payload: [UInt8], userHeaders: [UInt8]?)
    ) throws {
        try partitioning.validate()
        let metadataLength = streamID.encodedSize + topicID.encodedSize + partitioning.encodedSize + 4
        var cursor = 0
        base.storeBytes(of: UInt32(metadataLength).littleEndian, toByteOffset: cursor, as: UInt32.self)
        cursor += 4
        cursor += try writeIdentifier(streamID, to: base.advanced(by: cursor))
        cursor += try writeIdentifier(topicID, to: base.advanced(by: cursor))
        cursor += writePartitioning(partitioning, to: base.advanced(by: cursor))
        base.storeBytes(of: UInt32(count).littleEndian, toByteOffset: cursor, as: UInt32.self)
        cursor += 4

        let headerStart = cursor
        // Zero the 256-byte batch header; only nonzero fields are written below.
        base.advanced(by: headerStart).initializeMemory(as: UInt8.self, repeating: 0, count: headerSize)
        cursor += headerSize

        // Batch checksum covers 40 bytes of header meta fields (non-producer)
        // followed by each message frame's 8-byte checksum in order.
        let batchHashPrefixSize = 44
        let batchHashTotalSize = batchHashPrefixSize + count * 8

        func fillFramesAndHash(_ hashBase: UnsafeMutableRawPointer) -> UInt64 {
            for index in 0..<count {
                let (id, msgOriginTs, payload, userHeaders) = messageAt(index)
                let timestampDelta = UInt32(msgOriginTs - originTimestamp)
                let headersCount = userHeaders?.count ?? 0
                let payloadCount = payload.count
                let frameStart = cursor
                let framePtr = base.advanced(by: frameStart)
                framePtr.storeBytes(of: UInt64(0), toByteOffset: 0, as: UInt64.self)
                framePtr.storeBytes(of: id.low.littleEndian, toByteOffset: 8, as: UInt64.self)
                framePtr.storeBytes(of: id.high.littleEndian, toByteOffset: 16, as: UInt64.self)
                framePtr.storeBytes(of: UInt32(index).littleEndian, toByteOffset: 24, as: UInt32.self)
                framePtr.storeBytes(of: timestampDelta.littleEndian, toByteOffset: 28, as: UInt32.self)
                framePtr.storeBytes(of: UInt32(headersCount).littleEndian, toByteOffset: 32, as: UInt32.self)
                framePtr.storeBytes(of: UInt32(payloadCount).littleEndian, toByteOffset: 36, as: UInt32.self)
                framePtr.storeBytes(of: UInt64(0), toByteOffset: 40, as: UInt64.self)
                var pos = messageHeaderSize
                if payloadCount > 0 {
                    payload.withUnsafeBytes { src in
                        framePtr.advanced(by: pos).copyMemory(from: src.baseAddress!, byteCount: payloadCount)
                    }
                    pos += payloadCount
                }
                if let userHeaders, headersCount > 0 {
                    userHeaders.withUnsafeBytes { src in
                        framePtr.advanced(by: pos).copyMemory(from: src.baseAddress!, byteCount: headersCount)
                    }
                    pos += headersCount
                }
                let frameChecksum = XXH3.hash64(UnsafeRawBufferPointer(start: UnsafeRawPointer(framePtr.advanced(by: 8)), count: pos - 8))
                framePtr.storeBytes(of: frameChecksum.littleEndian, toByteOffset: 0, as: UInt64.self)
                hashBase.storeBytes(of: frameChecksum.littleEndian, toByteOffset: batchHashPrefixSize + index * 8, as: UInt64.self)
                cursor = frameStart + pos
            }
            let batchLength = UInt64(cursor - headerStart)
            // Write the 44-byte non-producer checksum prefix:
            // partitionID(0):8, baseOffset(0):8, baseTimestamp(0):8, originTimestamp:8, batchLength:8, messageCount:4.
            hashBase.storeBytes(of: UInt64(0), toByteOffset: 0, as: UInt64.self)
            hashBase.storeBytes(of: UInt64(0), toByteOffset: 8, as: UInt64.self)
            hashBase.storeBytes(of: UInt64(0), toByteOffset: 16, as: UInt64.self)
            hashBase.storeBytes(of: originTimestamp.littleEndian, toByteOffset: 24, as: UInt64.self)
            hashBase.storeBytes(of: batchLength.littleEndian, toByteOffset: 32, as: UInt64.self)
            hashBase.storeBytes(of: UInt32(count).littleEndian, toByteOffset: 40, as: UInt32.self)
            return XXH3.hash64(UnsafeRawBufferPointer(start: UnsafeRawPointer(hashBase), count: batchHashTotalSize))
        }

        let batchChecksum: UInt64
        if count <= 512 {
            batchChecksum = withUnsafeTemporaryAllocation(byteCount: batchHashTotalSize, alignment: 8) { buf in
                fillFramesAndHash(buf.baseAddress!)
            }
        } else {
            let heapBuf = UnsafeMutableRawPointer.allocate(byteCount: batchHashTotalSize, alignment: 8)
            defer { heapBuf.deallocate() }
            batchChecksum = fillFramesAndHash(heapBuf)
        }

        let headerPtr = base.advanced(by: headerStart)
        let batchLength = UInt64(cursor - headerStart)
        headerPtr.storeBytes(of: originTimestamp.littleEndian, toByteOffset: 24, as: UInt64.self)
        headerPtr.storeBytes(of: batchLength.littleEndian, toByteOffset: 32, as: UInt64.self)
        headerPtr.storeBytes(of: batchChecksum.littleEndian, toByteOffset: checksumOffset, as: UInt64.self)
        headerPtr.storeBytes(of: UInt32(count).littleEndian, toByteOffset: messageCountOffset, as: UInt32.self)
    }

    private static func writeIdentifier(_ id: Identifier, to ptr: UnsafeMutableRawPointer) throws -> Int {
        switch id.kind {
        case .numeric(let value):
            ptr.storeBytes(of: UInt8(1), toByteOffset: 0, as: UInt8.self)
            ptr.storeBytes(of: UInt8(4), toByteOffset: 1, as: UInt8.self)
            ptr.storeBytes(of: value.littleEndian, toByteOffset: 2, as: UInt32.self)
            return 6
        case .named(let name):
            let utf8 = name.utf8
            let len = utf8.count
            guard len >= 1, len <= Int(UInt8.max) else {
                throw WireError.validation("wire name must be 1-255 bytes, got \(len)")
            }
            ptr.storeBytes(of: UInt8(2), toByteOffset: 0, as: UInt8.self)
            ptr.storeBytes(of: UInt8(len), toByteOffset: 1, as: UInt8.self)
            var offset = 2
            for byte in utf8 {
                ptr.storeBytes(of: byte, toByteOffset: offset, as: UInt8.self)
                offset += 1
            }
            return offset
        }
    }

    private static func writePartitioning(_ partitioning: Partitioning, to ptr: UnsafeMutableRawPointer) -> Int {
        switch partitioning {
        case .balanced:
            ptr.storeBytes(of: UInt8(1), toByteOffset: 0, as: UInt8.self)
            ptr.storeBytes(of: UInt8(0), toByteOffset: 1, as: UInt8.self)
            return 2
        case .partition(let id):
            ptr.storeBytes(of: UInt8(2), toByteOffset: 0, as: UInt8.self)
            ptr.storeBytes(of: UInt8(4), toByteOffset: 1, as: UInt8.self)
            ptr.storeBytes(of: id.littleEndian, toByteOffset: 2, as: UInt32.self)
            return 6
        case .messagesKey(let key):
            ptr.storeBytes(of: UInt8(3), toByteOffset: 0, as: UInt8.self)
            ptr.storeBytes(of: UInt8(key.count), toByteOffset: 1, as: UInt8.self)
            if !key.isEmpty {
                key.withUnsafeBytes { src in
                    ptr.advanced(by: 2).copyMemory(from: src.baseAddress!, byteCount: key.count)
                }
            }
            return 2 + key.count
        }
    }

    /// Whether `[earliest, latest]` fits in a single batch's 32-bit
    /// microsecond timestamp delta (an empty range where `latest < earliest`
    /// always fits).
    static func fitsTimestampSpan(earliest: UInt64, latest: UInt64) -> Bool {
        latest < earliest || latest - earliest <= maxTimestampDelta
    }

    /// Validates that `[earliest, latest]` fits within ``maxTimestampDelta``,
    /// throwing ``IggyErrorCode/invalidMessageTimestampDelta`` otherwise.
    static func validateTimestampSpan(earliest: UInt64, latest: UInt64) throws {
        guard fitsTimestampSpan(earliest: earliest, latest: latest) else {
            throw IggyError(
                .invalidMessageTimestampDelta,
                context: "delta \(latest - earliest) microseconds exceeds the per-batch limit")
        }
    }

    /// The size of the body of a send request, after the checks of
    /// ``encodeSend(streamID:topicID:partitioning:messages:)`` that need no
    /// encoding, so a send is refused or waits before its batch is copied
    /// and hashed.
    static func sendSize(streamID: Identifier, topicID: Identifier, partitioning: Partitioning, messages: [IggyMessage]) throws -> Int {
        try sendMetrics(streamID: streamID, topicID: topicID, partitioning: partitioning, messages: messages).size
    }

    static func sendMetrics(
        streamID: Identifier, topicID: Identifier, partitioning: Partitioning, messages: [IggyMessage]
    ) throws -> (size: Int, originTimestamp: UInt64) {
        guard !messages.isEmpty else {
            throw IggyError(.invalidMessagesCount, context: "cannot encode an empty message batch")
        }
        let metadataLength = streamID.encodedSize + topicID.encodedSize + partitioning.encodedSize + 4
        var blobLength = 0
        var earliest = UInt64.max
        var latest = UInt64.min
        for message in messages {
            blobLength += messageHeaderSize + message.payload.count + (message.rawUserHeaders?.count ?? 0)
            let ts = message.originTimestamp.microseconds
            if ts < earliest { earliest = ts }
            if ts > latest { latest = ts }
        }
        guard headerSize + blobLength <= UInt32.max else {
            throw IggyError(.tooBigMessagePayload, context: "batch exceeds the frame size limit")
        }
        try validateTimestampSpan(earliest: earliest, latest: latest)
        return (4 + metadataLength + headerSize + blobLength, earliest)
    }

    static func sendSize(streamID: Identifier, topicID: Identifier, partitioning: Partitioning, messages: [OutgoingMessage]) throws -> Int {
        guard !messages.isEmpty else {
            throw IggyError(.invalidMessagesCount, context: "cannot encode an empty message batch")
        }
        let metadataLength = streamID.encodedSize + topicID.encodedSize + partitioning.encodedSize + 4
        let blobLength = messages.reduce(0) { $0 + messageHeaderSize + $1.payload.count + ($1.userHeaders?.count ?? 0) }
        guard headerSize + blobLength <= UInt32.max else {
            throw IggyError(.tooBigMessagePayload, context: "batch exceeds the frame size limit")
        }
        var earliest = UInt64.max
        var latest = UInt64.min
        for message in messages {
            earliest = min(earliest, message.originTimestamp)
            latest = max(latest, message.originTimestamp)
        }
        try validateTimestampSpan(earliest: earliest, latest: latest)
        return 4 + metadataLength + headerSize + blobLength
    }

    /// Decodes the batch records of a poll or fetch reply directly from a
    /// `ByteBuffer` without copying the section bytes into a heap array first.
    static func decodeMessages(_ buffer: ByteBuffer, expectedCount: UInt32, verifyChecksums: Bool = false) throws -> [IggyMessage] {
        try buffer.withUnsafeReadableBytes { raw in
            try decodeMessages(raw, expectedCount: expectedCount, verifyChecksums: verifyChecksums)
        }
    }

    /// Decodes the batch records of a poll reply body into messages. Layout
    /// is always validated; checksums only when asked, matching the Rust
    /// SDK's poll path.
    static func decodeMessages(_ bytes: ArraySlice<UInt8>, expectedCount: UInt32, verifyChecksums: Bool = false) throws -> [IggyMessage] {
        try bytes.withUnsafeBytes { raw in
            try decodeMessages(raw, expectedCount: expectedCount, verifyChecksums: verifyChecksums)
        }
    }

    private static func decodeMessages(_ raw: UnsafeRawBufferPointer, expectedCount: UInt32, verifyChecksums: Bool) throws -> [IggyMessage] {
        let totalBytes = raw.count
        var messages: [IggyMessage] = []
        let maxPossible = totalBytes / messageHeaderSize
        messages.reserveCapacity(min(Int(clamping: expectedCount), maxPossible))
        var position = 0
        let basePtr = raw.baseAddress
        while position < totalBytes {
            let header = try Header.decode(raw, offset: position)
            // The declared length is compared against what is left as a
            // `UInt64` before it is added, so a hostile value cannot overflow.
            let available = totalBytes - position
            guard header.batchLength <= UInt64(available) else {
                throw WireError.truncated(offset: position, need: Int(clamping: header.batchLength), have: available)
            }
            let batchEnd = position + Int(header.batchLength)
            var cursor = position + headerSize
            var frameChecksums = [UInt8]()
            if verifyChecksums {
                frameChecksums.reserveCapacity(Int(min(header.messageCount, UInt32(clamping: maxPossible))) * 8)
            }
            var counted: UInt32 = 0
            let batchBaseOffset = header.baseOffset
            let batchTimestamp = IggyTimestamp(microseconds: header.baseTimestamp)
            let batchOriginTimestamp = header.originTimestamp
            while cursor < batchEnd {
                let frame = try MessageHeader.decode(raw, offset: cursor, limit: batchEnd)
                let payloadStart = cursor + messageHeaderSize
                // Each length is checked against what is left before it is
                // added, so a hostile frame cannot overflow a 32-bit `Int`.
                guard frame.payloadLength <= UInt32(clamping: batchEnd - payloadStart) else {
                    throw WireError.truncated(offset: payloadStart, need: Int(clamping: frame.payloadLength), have: batchEnd - payloadStart)
                }
                let payloadLen = Int(frame.payloadLength)
                let payloadEnd = payloadStart + payloadLen
                guard frame.userHeadersLength <= UInt32(clamping: batchEnd - payloadEnd) else {
                    throw WireError.truncated(offset: payloadEnd, need: Int(clamping: frame.userHeadersLength), have: batchEnd - payloadEnd)
                }
                let headersLen = Int(frame.userHeadersLength)
                let headersEnd = payloadEnd + headersLen
                if verifyChecksums {
                    let computed = XXH3.hash64(UnsafeRawBufferPointer(start: basePtr!.advanced(by: cursor + 8), count: headersEnd - (cursor + 8)))
                    guard computed == frame.checksum else {
                        throw WireError.invalidMessageChecksum(
                            stored: frame.checksum, computed: computed, offset: batchBaseOffset &+ UInt64(frame.offsetDelta))
                    }
                    let csumSlice = UnsafeRawBufferPointer(start: basePtr!.advanced(by: cursor), count: 8)
                    frameChecksums.append(contentsOf: csumSlice)
                }
                let payload: [UInt8]
                if payloadLen > 0 {
                    payload = [UInt8](unsafeUninitializedCapacity: payloadLen) { dest, count in
                        dest.baseAddress!.withMemoryRebound(to: UInt8.self, capacity: payloadLen) { dst in
                            UnsafeMutableRawPointer(dst).copyMemory(from: basePtr!.advanced(by: payloadStart), byteCount: payloadLen)
                        }
                        count = payloadLen
                    }
                } else {
                    payload = []
                }
                let userHeaders: [UInt8]?
                if headersLen > 0 {
                    userHeaders = [UInt8](unsafeUninitializedCapacity: headersLen) { dest, count in
                        dest.baseAddress!.withMemoryRebound(to: UInt8.self, capacity: headersLen) { dst in
                            UnsafeMutableRawPointer(dst).copyMemory(from: basePtr!.advanced(by: payloadEnd), byteCount: headersLen)
                        }
                        count = headersLen
                    }
                } else {
                    userHeaders = nil
                }
                messages.append(
                    IggyMessage(
                        id: frame.id,
                        offset: batchBaseOffset &+ UInt64(frame.offsetDelta),
                        timestamp: batchTimestamp,
                        originTimestamp: IggyTimestamp(microseconds: batchOriginTimestamp &+ UInt64(frame.timestampDelta)),
                        checksum: frame.checksum,
                        payload: payload,
                        rawUserHeaders: userHeaders))
                counted += 1
                cursor = headersEnd
            }
            // The layout rule holds on every path, as in the Rust `LayoutOnly`
            // decode; only the checksum work is optional.
            guard counted == header.messageCount else {
                throw WireError.validation("batch frames do not tile message_count exactly")
            }
            if verifyChecksums {
                let computed = checksum(header: header, frameChecksums: frameChecksums)
                guard computed == header.batchChecksum else {
                    throw WireError.invalidBatchChecksum(stored: header.batchChecksum, computed: computed)
                }
            }
            position = batchEnd
        }
        // The reply prefix states how many messages follow, so a body that
        // holds fewer or more batches than it declares is malformed.
        guard UInt64(messages.count) == UInt64(expectedCount) else {
            throw WireError.validation("reply declares \(expectedCount) messages but its batches hold \(messages.count)")
        }
        return messages
    }

    static func decodePrefixMessages(_ buffer: ByteBuffer) -> [IggyMessage] {
        buffer.withUnsafeReadableBytes { decodePrefixMessages($0) }
    }

    /// Decodes valid messages from the front of `bytes` up to the first
    /// malformed batch or message frame, for salvaging already-committed
    /// prefix messages of a partition that left its group assignment.
    static func decodePrefixMessages(_ bytes: ArraySlice<UInt8>) -> [IggyMessage] {
        bytes.withUnsafeBytes { decodePrefixMessages($0) }
    }

    private static func decodePrefixMessages(_ raw: UnsafeRawBufferPointer) -> [IggyMessage] {
        let totalBytes = raw.count
        var messages: [IggyMessage] = []
        var position = 0
        let basePtr = raw.baseAddress
        while position < totalBytes {
            guard let header = try? Header.decode(raw, offset: position) else {
                break
            }
            let available = totalBytes - position
            let batchEnd = header.batchLength <= UInt64(available) ? position + Int(header.batchLength) : totalBytes
            var cursor = position + headerSize
            var counted: UInt32 = 0
            var complete = header.batchLength <= UInt64(available)
            while cursor < batchEnd, counted < header.messageCount {
                guard let frame = try? MessageHeader.decode(raw, offset: cursor, limit: batchEnd) else {
                    complete = false
                    break
                }
                let payloadStart = cursor + messageHeaderSize
                guard frame.payloadLength <= UInt32(clamping: batchEnd - payloadStart) else {
                    complete = false
                    break
                }
                let payloadLen = Int(frame.payloadLength)
                let payloadEnd = payloadStart + payloadLen
                guard frame.userHeadersLength <= UInt32(clamping: batchEnd - payloadEnd) else {
                    complete = false
                    break
                }
                let headersLen = Int(frame.userHeadersLength)
                let headersEnd = payloadEnd + headersLen
                let payload: [UInt8] =
                    payloadLen > 0
                    ? [UInt8](unsafeUninitializedCapacity: payloadLen) { dest, count in
                        UnsafeMutableRawPointer(dest.baseAddress!).copyMemory(from: basePtr!.advanced(by: payloadStart), byteCount: payloadLen)
                        count = payloadLen
                    }
                    : []
                let userHeaders: [UInt8]? =
                    headersLen > 0
                    ? [UInt8](unsafeUninitializedCapacity: headersLen) { dest, count in
                        UnsafeMutableRawPointer(dest.baseAddress!).copyMemory(from: basePtr!.advanced(by: payloadEnd), byteCount: headersLen)
                        count = headersLen
                    }
                    : nil
                messages.append(
                    IggyMessage(
                        id: frame.id,
                        offset: header.baseOffset &+ UInt64(frame.offsetDelta),
                        timestamp: IggyTimestamp(microseconds: header.baseTimestamp),
                        originTimestamp: IggyTimestamp(microseconds: header.originTimestamp &+ UInt64(frame.timestampDelta)),
                        checksum: frame.checksum,
                        payload: payload,
                        rawUserHeaders: userHeaders))
                counted += 1
                cursor = headersEnd
            }
            guard complete, counted == header.messageCount, cursor == batchEnd else {
                break
            }
            position = batchEnd
        }
        return messages
    }
}
