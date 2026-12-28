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
            guard bytes.count >= Batch.headerSize else {
                throw WireError.truncated(offset: 0, need: Batch.headerSize, have: bytes.count)
            }
            let start = bytes.startIndex
            let batchLength = UInt64(littleEndianBytes: bytes[start + 32..<start + 40])
            guard batchLength >= Batch.headerSize, batchLength <= UInt64(Int.max) else {
                throw WireError.validation("batch length must cover the batch header")
            }
            // Every encoder zeroes the reserved region; admitting nonzero bytes
            // would let unchecksummed data ride the header.
            guard bytes[start + Batch.reservedOffset..<start + Batch.headerSize].allSatisfy({ $0 == 0 }) else {
                throw WireError.validation("batch header reserved bytes must be zero")
            }
            return Header(
                partitionID: UInt64(littleEndianBytes: bytes[start..<start + 8]),
                baseOffset: UInt64(littleEndianBytes: bytes[start + 8..<start + 16]),
                baseTimestamp: UInt64(littleEndianBytes: bytes[start + 16..<start + 24]),
                originTimestamp: UInt64(littleEndianBytes: bytes[start + 24..<start + 32]),
                batchLength: batchLength,
                batchChecksum: UInt64(littleEndianBytes: bytes[start + Batch.checksumOffset..<start + Batch.checksumOffset + 8]),
                messageCount: UInt32(littleEndianBytes: bytes[start + Batch.messageCountOffset..<start + Batch.messageCountOffset + 4]),
                producer: try decodeProducer(bytes))
        }

        /// The producer section of a header that `decode` already bounds-checked.
        private static func decodeProducer(_ bytes: ArraySlice<UInt8>) throws -> Producer? {
            let start = bytes.startIndex + Batch.producerOffset
            let section = bytes[start..<bytes.startIndex + Batch.reservedOffset]
            let malformed = WireError.validation("batch header producer section is malformed")
            switch bytes[start] {
            case 0:
                guard section.allSatisfy({ $0 == 0 }) else { throw malformed }
                return nil
            case 1:
                guard bytes[start + 1..<start + 4].allSatisfy({ $0 == 0 }),
                    bytes[start + 14..<start + 16].allSatisfy({ $0 == 0 })
                else { throw malformed }
                let producer = Producer(
                    producerID: UInt64(littleEndianBytes: bytes[start + 4..<start + 12]),
                    epoch: UInt16(littleEndianBytes: bytes[start + 12..<start + 14]),
                    baseSequence: UInt32(littleEndianBytes: bytes[start + 16..<start + 20]))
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
            guard bytes.count >= Batch.messageHeaderSize else {
                throw WireError.truncated(offset: 0, need: Batch.messageHeaderSize, have: bytes.count)
            }
            let start = bytes.startIndex
            guard UInt64(littleEndianBytes: bytes[start + 40..<start + 48]) == 0 else {
                throw WireError.validation("message frame reserved bytes must be zero")
            }
            return MessageHeader(
                checksum: UInt64(littleEndianBytes: bytes[start..<start + 8]),
                id: UInt128Value(littleEndianBytes: bytes[start + 8..<start + 24]),
                offsetDelta: UInt32(littleEndianBytes: bytes[start + 24..<start + 28]),
                timestampDelta: UInt32(littleEndianBytes: bytes[start + 28..<start + 32]),
                userHeadersLength: UInt32(littleEndianBytes: bytes[start + 32..<start + 36]),
                payloadLength: UInt32(littleEndianBytes: bytes[start + 36..<start + 40]))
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

    /// Encodes the body of a send request:
    /// `[metadata_len:u32][stream][topic][partitioning][count:u32][batch]`.
    static func encodeSend(streamID: Identifier, topicID: Identifier, partitioning: Partitioning, messages: [OutgoingMessage]) throws -> [UInt8] {
        let size = try sendSize(streamID: streamID, topicID: topicID, partitioning: partitioning, messages: messages)
        let metadataLength = streamID.encodedSize + topicID.encodedSize + partitioning.encodedSize + 4
        var writer = ByteWriter(capacity: size)
        writer.write(UInt32(metadataLength))
        try streamID.encode(into: &writer)
        try topicID.encode(into: &writer)
        try partitioning.encode(into: &writer)
        writer.write(UInt32(messages.count))

        let originTimestamp = messages.lazy.map(\.originTimestamp).min() ?? 0
        let headerStart = writer.count
        writer.writeZeros(headerSize)

        var frameChecksums = [UInt8]()
        frameChecksums.reserveCapacity(messages.count * 8)
        for (index, message) in messages.enumerated() {
            let timestampDelta = message.originTimestamp - originTimestamp
            let headers = message.userHeaders ?? []
            let frameStart = writer.count
            writer.write(UInt64(0))
            writer.write(message.id)
            writer.write(UInt32(index))
            writer.write(UInt32(timestampDelta))
            writer.write(UInt32(headers.count))
            writer.write(UInt32(message.payload.count))
            writer.write(UInt64(0))
            writer.write(message.payload)
            writer.write(headers)
            let checksum = XXH3.hash64(writer.bytes[(frameStart + 8)...])
            writer.overwrite(at: frameStart, with: checksum)
            withUnsafeBytes(of: checksum.littleEndian) { frameChecksums.append(contentsOf: $0) }
        }

        var header = Header(
            partitionID: 0, baseOffset: 0, baseTimestamp: 0, originTimestamp: originTimestamp, batchLength: UInt64(writer.count - headerStart),
            batchChecksum: 0, messageCount: UInt32(messages.count))
        header.batchChecksum = Self.checksum(header: header, frameChecksums: frameChecksums)
        writer.overwrite(at: headerStart, with: header.encode())
        return writer.bytes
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

    /// Decodes the batch records of a poll reply body into messages. Layout
    /// is always validated; checksums only when asked, matching the Rust
    /// SDK's poll path.
    static func decodeMessages(_ bytes: ArraySlice<UInt8>, expectedCount: UInt32, verifyChecksums: Bool = false) throws -> [IggyMessage] {
        var messages: [IggyMessage] = []
        messages.reserveCapacity(Int(min(expectedCount, 4096)))
        var position = bytes.startIndex
        while position < bytes.endIndex {
            let header = try Header.decode(bytes[position...])
            // The declared length is compared against what is left as a
            // `UInt64` before it is added, so a hostile value cannot overflow.
            let available = bytes.endIndex - position
            guard header.batchLength <= UInt64(available) else {
                throw WireError.truncated(offset: position - bytes.startIndex, need: Int(clamping: header.batchLength), have: available)
            }
            let batchEnd = position + Int(header.batchLength)
            var cursor = position + headerSize
            var frameChecksums = [UInt8]()
            var counted: UInt32 = 0
            while cursor < batchEnd {
                let frame = try MessageHeader.decode(bytes[cursor..<batchEnd])
                let payloadStart = cursor + messageHeaderSize
                // Each length is checked against what is left before it is
                // added, so a hostile frame cannot overflow a 32-bit `Int`.
                guard frame.payloadLength <= UInt32(clamping: batchEnd - payloadStart) else {
                    throw WireError.truncated(offset: payloadStart - bytes.startIndex, need: Int(clamping: frame.payloadLength), have: batchEnd - payloadStart)
                }
                let payloadEnd = payloadStart + Int(frame.payloadLength)
                guard frame.userHeadersLength <= UInt32(clamping: batchEnd - payloadEnd) else {
                    throw WireError.truncated(offset: payloadEnd - bytes.startIndex, need: Int(clamping: frame.userHeadersLength), have: batchEnd - payloadEnd)
                }
                let headersEnd = payloadEnd + Int(frame.userHeadersLength)
                if verifyChecksums {
                    let computed = XXH3.hash64(bytes[(cursor + 8)..<headersEnd])
                    guard computed == frame.checksum else {
                        throw WireError.invalidMessageChecksum(
                            stored: frame.checksum, computed: computed, offset: header.baseOffset &+ UInt64(frame.offsetDelta))
                    }
                    frameChecksums.append(contentsOf: bytes[cursor..<cursor + 8])
                }
                let payload = Array(bytes[payloadStart..<payloadEnd])
                let userHeaders = frame.userHeadersLength > 0 ? Array(bytes[payloadEnd..<headersEnd]) : nil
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

    /// Decodes valid messages from the front of `bytes` up to the first
    /// malformed batch or message frame, for salvaging already-committed
    /// prefix messages of a partition that left its group assignment.
    static func decodePrefixMessages(_ bytes: ArraySlice<UInt8>) -> [IggyMessage] {
        var messages: [IggyMessage] = []
        var position = bytes.startIndex
        while position < bytes.endIndex {
            guard let header = try? Header.decode(bytes[position...]) else {
                break
            }
            let available = bytes.endIndex - position
            let batchEnd = header.batchLength <= UInt64(available) ? position + Int(header.batchLength) : bytes.endIndex
            var cursor = position + headerSize
            var counted: UInt32 = 0
            var complete = header.batchLength <= UInt64(available)
            while cursor < batchEnd, counted < header.messageCount {
                guard let frame = try? MessageHeader.decode(bytes[cursor..<batchEnd]) else {
                    complete = false
                    break
                }
                let payloadStart = cursor + messageHeaderSize
                guard frame.payloadLength <= UInt32(clamping: batchEnd - payloadStart) else {
                    complete = false
                    break
                }
                let payloadEnd = payloadStart + Int(frame.payloadLength)
                guard frame.userHeadersLength <= UInt32(clamping: batchEnd - payloadEnd) else {
                    complete = false
                    break
                }
                let headersEnd = payloadEnd + Int(frame.userHeadersLength)
                let payload = Array(bytes[payloadStart..<payloadEnd])
                let userHeaders = frame.userHeadersLength > 0 ? Array(bytes[payloadEnd..<headersEnd]) : nil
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
