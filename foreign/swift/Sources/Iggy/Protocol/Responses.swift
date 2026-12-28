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

/// Response body decoders, one per reply shape, mirroring
/// `core/binary_protocol/src/responses` and the domain conversions of
/// `core/common/src/wire_conversions.rs`. Every decoder takes the body that
/// follows the consensus header, with the result section already stripped.
enum Responses {
    /// Sentinel the wire uses for "no authenticated user".
    private static let noUserID = UInt32.max

    /// Runs a decoder, mapping codec failures onto the `invalidCommand` error
    /// the Rust SDK raises for an unreadable body.
    static func decode<T>(_ body: ArraySlice<UInt8>, _ decoder: (inout ByteReader) throws -> T) throws -> T {
        var reader = ByteReader(body)
        do {
            return try decoder(&reader)
        } catch let error as WireError {
            throw error.iggyError
        }
    }

    // MARK: Streams

    static func stream(from reader: inout ByteReader) throws -> StreamInfo {
        let id = try reader.readUInt32()
        let createdAt = try reader.readUInt64()
        let topicsCount = try reader.readUInt32()
        let sizeBytes = try reader.readUInt64()
        let messagesCount = try reader.readUInt64()
        let name = try reader.readName()
        let explicit = try reader.readPrefixedBytes()
        let derived = try reader.readPrefixedBytes()
        let options = try OptionsBlock.decodeSplit(explicit: explicit, derived: derived)
        return StreamInfo(
            id: id, createdAt: IggyTimestamp(microseconds: createdAt), name: name, sizeBytes: sizeBytes, messagesCount: messagesCount, topicsCount: topicsCount,
            options: options)
    }

    static func streamDetails(_ body: ArraySlice<UInt8>) throws -> StreamDetails {
        try decode(body) { reader in
            let stream = try stream(from: &reader)
            var topics: [Topic] = []
            for _ in 0..<stream.topicsCount {
                topics.append(try topic(from: &reader))
            }
            return StreamDetails(
                id: stream.id, createdAt: stream.createdAt, name: stream.name, sizeBytes: stream.sizeBytes, messagesCount: stream.messagesCount,
                topicsCount: stream.topicsCount, topics: topics, options: stream.options)
        }
    }

    // MARK: Topics

    static func topic(from reader: inout ByteReader) throws -> Topic {
        let id = try reader.readUInt32()
        let createdAt = try reader.readUInt64()
        let partitionsCount = try reader.readUInt32()
        let sizeBytes = try reader.readUInt64()
        let messagesCount = try reader.readUInt64()
        let name = try reader.readName()
        let explicit = try reader.readPrefixedBytes()
        let derived = try reader.readPrefixedBytes()
        return Topic(
            id: id, createdAt: IggyTimestamp(microseconds: createdAt), name: name, sizeBytes: sizeBytes, messagesCount: messagesCount,
            partitionsCount: partitionsCount, options: try OptionsBlock.decodeSplit(explicit: explicit, derived: derived))
    }

    static func partition(from reader: inout ByteReader) throws -> Partition {
        let id = try reader.readUInt32()
        let createdAt = try reader.readUInt64()
        let segmentsCount = try reader.readUInt32()
        let currentOffset = try reader.readUInt64()
        let sizeBytes = try reader.readUInt64()
        let messagesCount = try reader.readUInt64()
        let context = try PartitionContext.decode(from: &reader)
        let members = try nodes(from: &reader)
        let inSyncMembers = try nodes(from: &reader)
        return Partition(
            id: id, createdAt: IggyTimestamp(microseconds: createdAt),
            segmentsCount: segmentsCount, currentOffset: currentOffset,
            sizeBytes: sizeBytes, messagesCount: messagesCount, context: context,
            members: members, inSyncMembers: inSyncMembers)
    }

    /// `[count: u8][ids: count x u8]`, one node list of a partition.
    private static func nodes(from reader: inout ByteReader) throws -> [UInt8] {
        let count = Int(try reader.readUInt8())
        return Array(try reader.readBytes(count))
    }

    static func topicDetails(_ body: ArraySlice<UInt8>) throws -> TopicDetails {
        try decode(body) { reader in
            let topic = try topic(from: &reader)
            var partitions: [Partition] = []
            for _ in 0..<topic.partitionsCount {
                partitions.append(try partition(from: &reader))
            }
            partitions.sort { $0.id < $1.id }
            return TopicDetails(topic: topic, partitions: partitions)
        }
    }

    // MARK: Consumer groups

    static func consumerGroup(from reader: inout ByteReader) throws -> ConsumerGroup {
        let id = try reader.readUInt32()
        let partitionsCount = try reader.readUInt32()
        let membersCount = try reader.readUInt32()
        let name = try reader.readName()
        return ConsumerGroup(id: id, name: name, partitionsCount: partitionsCount, membersCount: membersCount)
    }

    static func consumerGroupDetails(_ body: ArraySlice<UInt8>) throws -> ConsumerGroupDetails {
        try decode(body) { reader in
            let group = try consumerGroup(from: &reader)
            var members: [ConsumerGroupMember] = []
            for _ in 0..<group.membersCount {
                let id = try reader.readUInt32()
                let partitionsCount = try reader.readUInt32()
                var partitions: [UInt32] = []
                for _ in 0..<partitionsCount {
                    partitions.append(try reader.readUInt32())
                }
                members.append(ConsumerGroupMember(id: id, partitionsCount: partitionsCount, partitions: partitions))
            }
            return ConsumerGroupDetails(
                id: group.id, name: group.name, partitionsCount: group.partitionsCount, membersCount: group.membersCount, members: members)
        }
    }

    static func consumerGroupAssignment(_ body: ArraySlice<UInt8>) throws -> ConsumerGroupAssignment {
        try decode(body) { reader in
            let generation = try reader.readUInt64()
            let count = try reader.readUInt32()
            var partitions: [UInt32] = []
            for _ in 0..<count {
                partitions.append(try reader.readUInt32())
            }
            return ConsumerGroupAssignment(generation: generation, partitions: partitions)
        }
    }

    // MARK: Consumer offsets

    static func consumerOffset(_ body: ArraySlice<UInt8>) throws -> ConsumerOffsetInfo {
        try decode(body) { reader in
            ConsumerOffsetInfo(partitionID: try reader.readUInt32(), currentOffset: try reader.readUInt64(), storedOffset: try reader.readUInt64())
        }
    }

    // MARK: Clients

    private static func transportName(_ code: UInt8) -> String {
        switch code {
        case 1: "TCP"
        case 2: "QUIC"
        case 3: "HTTP"
        case 4: "WebSocket"
        case 5: "IPC"
        default: "Unknown"
        }
    }

    static func client(from reader: inout ByteReader) throws -> ClientInfo {
        let clientID = try reader.readUInt32()
        let userID = try reader.readUInt32()
        let transport = try reader.readUInt8()
        let address = try reader.readLongString()
        let consumerGroupsCount = try reader.readUInt32()
        return ClientInfo(
            clientID: clientID, userID: userID == noUserID ? nil : userID, address: address, transport: transportName(transport),
            consumerGroupsCount: consumerGroupsCount)
    }

    static func clientDetails(_ body: ArraySlice<UInt8>) throws -> ClientInfoDetails {
        try decode(body) { reader in
            let client = try client(from: &reader)
            var groups: [ConsumerGroupInfo] = []
            for _ in 0..<client.consumerGroupsCount {
                groups.append(ConsumerGroupInfo(streamID: try reader.readUInt32(), topicID: try reader.readUInt32(), groupID: try reader.readUInt32()))
            }
            return ClientInfoDetails(
                clientID: client.clientID, userID: client.userID, address: client.address, transport: client.transport,
                consumerGroupsCount: client.consumerGroupsCount, consumerGroups: groups)
        }
    }

    static func clients(_ body: ArraySlice<UInt8>) throws -> [ClientInfo] {
        try decode(body) { reader in
            var clients: [ClientInfo] = []
            while !reader.isAtEnd {
                clients.append(try client(from: &reader))
            }
            return clients
        }
    }

    // MARK: Users

    static func user(from reader: inout ByteReader) throws -> UserInfo {
        let id = try reader.readUInt32()
        let createdAt = try reader.readUInt64()
        let statusCode = try reader.readUInt8()
        let username = try reader.readName()
        let explicit = try reader.readPrefixedBytes()
        let derived = try reader.readPrefixedBytes()
        let options = try OptionsBlock.decodeSplit(explicit: explicit, derived: derived)
        guard let status = UserStatus(rawValue: statusCode) else {
            throw IggyError(.invalidUserStatus, context: "unknown user status \(statusCode)")
        }
        return UserInfo(id: id, createdAt: IggyTimestamp(microseconds: createdAt), status: status, username: username, options: options)
    }

    static func userDetails(_ body: ArraySlice<UInt8>) throws -> UserInfoDetails {
        try decode(body) { reader in
            let user = try user(from: &reader)
            let flag = try reader.readUInt8()
            var permissions: Permissions?
            if flag == 0 {
                try reader.skip(3)
            } else {
                var permissionsReader = ByteReader(try reader.readPrefixedBytes())
                permissions = try Permissions.decode(from: &permissionsReader)
            }
            return UserInfoDetails(
                id: user.id, createdAt: user.createdAt, status: user.status, username: user.username, permissions: permissions, options: user.options)
        }
    }

    struct LoginRegister {
        let userID: UInt32
        let session: UInt64
        let serverProtocolVersion: ProtocolVersion
        let serverVersion: String
    }

    static func loginRegister(_ body: ArraySlice<UInt8>) throws -> LoginRegister {
        try decode(body) { reader in
            LoginRegister(
                userID: try reader.readUInt32(), session: try reader.readUInt64(),
                serverProtocolVersion: ProtocolVersion(packed: try reader.readUInt32()), serverVersion: try reader.readName())
        }
    }

    static func identity(_ body: ArraySlice<UInt8>) throws -> IdentityInfo {
        try decode(body) { reader in IdentityInfo(userID: try reader.readUInt32()) }
    }

    // MARK: Personal access tokens

    static func rawPersonalAccessToken(_ body: ArraySlice<UInt8>) throws -> RawPersonalAccessToken {
        try decode(body) { reader in RawPersonalAccessToken(token: try reader.readName()) }
    }

    static func personalAccessTokens(_ body: ArraySlice<UInt8>) throws -> [PersonalAccessTokenInfo] {
        try decode(body) { reader in
            var tokens: [PersonalAccessTokenInfo] = []
            while !reader.isAtEnd {
                let name = try reader.readName()
                let expiry = try reader.readUInt64()
                tokens.append(PersonalAccessTokenInfo(name: name, expiresAt: expiry == 0 ? nil : IggyTimestamp(microseconds: expiry)))
            }
            return tokens
        }
    }

    // MARK: System

    static func stats(_ body: ArraySlice<UInt8>) throws -> Stats {
        try decode(body) { reader in
            let processID = try reader.readUInt32()
            let cpuUsage = try reader.readFloat()
            let totalCPUUsage = try reader.readFloat()
            let memoryUsage = try reader.readUInt64()
            let totalMemory = try reader.readUInt64()
            let availableMemory = try reader.readUInt64()
            let runTime = try reader.readUInt64()
            let startTime = try reader.readUInt64()
            let readBytes = try reader.readUInt64()
            let writtenBytes = try reader.readUInt64()
            let messagesSizeBytes = try reader.readUInt64()
            let streamsCount = try reader.readUInt32()
            let topicsCount = try reader.readUInt32()
            let partitionsCount = try reader.readUInt32()
            let segmentsCount = try reader.readUInt32()
            let messagesCount = try reader.readUInt64()
            let clientsCount = try reader.readUInt32()
            let consumerGroupsCount = try reader.readUInt32()
            let hostname = try reader.readLongString()
            let osName = try reader.readLongString()
            let osVersion = try reader.readLongString()
            let kernelVersion = try reader.readLongString()
            let serverVersion = try reader.readLongString()
            let semver = try reader.readUInt32()
            let cacheCount = try reader.readUInt32()
            var cacheMetrics: [CacheMetrics] = []
            for _ in 0..<cacheCount {
                cacheMetrics.append(
                    CacheMetrics(
                        streamID: try reader.readUInt32(), topicID: try reader.readUInt32(), partitionID: try reader.readUInt32(),
                        hits: try reader.readUInt64(), misses: try reader.readUInt64(), hitRatio: try reader.readFloat()))
            }
            let threadsCount = try reader.readUInt32()
            let freeDiskSpace = try reader.readUInt64()
            let totalDiskSpace = try reader.readUInt64()
            // The open-files pair is an optional tail: a server older than it
            // ends the reply here and both read as 0, while a tail shorter
            // than 16 bytes fails the decode, as in the Rust crate.
            var openFilesCount: UInt64 = 0
            var openFilesLimit: UInt64 = 0
            if !reader.isAtEnd {
                openFilesCount = try reader.readUInt64()
                openFilesLimit = try reader.readUInt64()
            }
            return Stats(
                processID: processID, cpuUsage: cpuUsage, totalCPUUsage: totalCPUUsage, memoryUsage: memoryUsage,
                totalMemory: totalMemory, availableMemory: availableMemory, runTime: .microseconds(Int64(clamping: runTime)),
                startTime: IggyTimestamp(microseconds: startTime), readBytes: readBytes, writtenBytes: writtenBytes,
                messagesSizeBytes: messagesSizeBytes, streamsCount: streamsCount, topicsCount: topicsCount,
                partitionsCount: partitionsCount, segmentsCount: segmentsCount, messagesCount: messagesCount,
                clientsCount: clientsCount, consumerGroupsCount: consumerGroupsCount, hostname: hostname, osName: osName,
                osVersion: osVersion, kernelVersion: kernelVersion, iggyServerVersion: serverVersion,
                iggyServerSemver: semver == 0 ? nil : semver, cacheMetrics: cacheMetrics, threadsCount: threadsCount,
                freeDiskSpace: freeDiskSpace, totalDiskSpace: totalDiskSpace, openFilesCount: openFilesCount, openFilesLimit: openFilesLimit)
        }
    }

    static func clusterMetadata(_ body: ArraySlice<UInt8>) throws -> ClusterMetadata {
        try decode(body) { reader in
            let name = try reader.readLongString()
            let count = try reader.readUInt32()
            var nodes: [ClusterNode] = []
            for _ in 0..<count {
                nodes.append(try clusterNode(from: &reader))
            }
            return ClusterMetadata(name: name, nodes: nodes)
        }
    }

    static func clusterIdentity(_ body: ArraySlice<UInt8>) throws -> ClusterIdentity {
        try decode(body) { reader in
            let name = try reader.readLongString()
            let geoOrigin = try reader.readLongString()
            let hasClusterUID = try reader.readUInt8()
            guard hasClusterUID <= 1 else {
                throw IggyError(.invalidCommand, context: "has_cluster_uid must be 0 or 1, got \(hasClusterUID)")
            }
            // The uid is on the wire in both cases, zero without the marker.
            let clusterUID = try reader.readUInt128()
            return ClusterIdentity(
                name: name, geoOrigin: geoOrigin.isEmpty ? nil : geoOrigin, clusterUID: hasClusterUID == 1 ? ClusterUID(clusterUID) : nil)
        }
    }

    static func clusterNode(from reader: inout ByteReader) throws -> ClusterNode {
        let replicaID = try reader.readUInt8()
        let name = try reader.readLongString()
        let ip = try reader.readLongString()
        let endpoints = TransportEndpoints(
            tcp: try reader.readUInt16(), quic: try reader.readUInt16(), http: try reader.readUInt16(), websocket: try reader.readUInt16())
        let roleCode = try reader.readUInt8()
        let statusCode = try reader.readUInt8()
        guard let role = ClusterNodeRole(rawValue: roleCode) else {
            throw IggyError(.invalidCommand, context: "unknown cluster node role \(roleCode)")
        }
        guard let status = ClusterNodeStatus(rawValue: statusCode) else {
            throw IggyError(.invalidCommand, context: "unknown cluster node status \(statusCode)")
        }
        return ClusterNode(replicaID: replicaID, name: name, ip: ip, endpoints: endpoints, role: role, status: status)
    }

    static func optionSpecs(_ body: ArraySlice<UInt8>) throws -> [OptionSpec] {
        try decode(body) { reader in
            let count = try reader.readUInt32()
            var specs: [OptionSpec] = []
            for _ in 0..<count {
                let key = try reader.readName()
                let kindCode = try reader.readUInt8()
                let flags = OptionFlags(rawValue: try reader.readUInt8())
                let defaultValue = Array(try reader.readPrefixedBytes())
                let description = String(decoding: try reader.readPrefixedBytes(), as: UTF8.self)
                guard let kind = HeaderKind(rawValue: kindCode) else {
                    throw IggyError(.invalidHeaderKind, context: "unknown option kind \(kindCode)")
                }
                specs.append(OptionSpec(key: key, kind: kind, flags: flags, defaultValue: defaultValue, description: description))
            }
            return specs
        }
    }

    // MARK: List pages

    /// Decodes the reply of a list command, `[next_len:u8][next][count:u32][item]*`,
    /// with the item decoder of its command. A body short of `count` items, or
    /// with bytes after them, is refused. A next of no bytes marks the last
    /// page. Any other next keeps its bytes as they came, because only the
    /// server reads them.
    static func page<Item: Sendable & Hashable>(_ body: ArraySlice<UInt8>, item: (inout ByteReader) throws -> Item) throws -> Page<Item> {
        try decode(body) { reader in
            let nextLength = Int(try reader.readUInt8())
            let next = PageCursor(bytes: Array(try reader.readBytes(nextLength)))
            let count = try reader.readCount()
            var items: [Item] = []
            // A server sends at most maxLimit items, so a larger count does
            // not size the allocation.
            items.reserveCapacity(min(count, Int(PageQuery.maxLimit)))
            for _ in 0..<count {
                items.append(try item(&reader))
            }
            guard reader.isAtEnd else {
                throw WireError.validation("\(reader.remaining) trailing bytes after a page")
            }
            return Page(items: items, next: next)
        }
    }

    // MARK: Metadata changes

    /// Decodes a `GetMetadataChanges` reply:
    /// `[status:u8][phase:u8][has_log_id:u8][log_id:u128][oldest_op:u64][retained_since:u64][head_op:u64]`
    /// `[has_next:u8][cursor:44][has_more:u8][records_count:u32][record]*[items_count:u32][item]*[token_len:u16][token]`.
    /// A changes page carries only records, a current page only items and a token.
    static func metadataChanges(_ body: ArraySlice<UInt8>) throws -> MetadataChanges {
        try decode(body) { reader in
            let statusCode = try reader.readUInt8()
            guard let status = MetadataChangeStatus(rawValue: statusCode) else {
                throw WireError.validation("unknown metadata change status \(statusCode)")
            }
            let phaseCode = try reader.readUInt8()
            guard let phase = MetadataChangePhase(rawValue: phaseCode) else {
                throw WireError.validation("unknown metadata change phase \(phaseCode)")
            }
            var logID: UInt128Value?
            if try reader.readFlag() {
                logID = try reader.readUInt128()
            }
            let oldestOp = try reader.readUInt64()
            let retainedSince = try reader.readTimestamp()
            let headOp = try reader.readUInt64()
            var next: MetadataChangeCursor?
            if try reader.readFlag() {
                next = try MetadataChangeCursor.decode(from: &reader)
            }
            let hasMore = try reader.readFlag()
            let recordsCount = try reader.readCount()
            var records: [MetadataChangeRecord] = []
            records.reserveCapacity(min(recordsCount, reader.remaining / metadataChangeRecordMinimumSize))
            for _ in 0..<recordsCount {
                records.append(try metadataChangeRecord(from: &reader))
            }
            let itemsCount = try reader.readCount()
            var items: [MetadataCurrentItem] = []
            items.reserveCapacity(min(itemsCount, reader.remaining / metadataItemMinimumSize))
            for _ in 0..<itemsCount {
                items.append(try metadataItem(from: &reader))
            }
            let tokenLength = Int(try reader.readUInt16())
            var currentPageToken: MetadataCurrentPageToken?
            if tokenLength != 0 {
                var tokenReader = ByteReader(try reader.readBytes(tokenLength))
                currentPageToken = try MetadataCurrentPageToken.decode(from: &tokenReader)
                guard tokenReader.isAtEnd else {
                    throw WireError.validation("trailing bytes after a page token")
                }
            }
            let holdsOtherContent = phase == .changes ? !items.isEmpty || currentPageToken != nil : !records.isEmpty
            guard !holdsOtherContent else {
                throw WireError.validation("a changes page carries only records and a current page only items")
            }
            return MetadataChanges(
                status: status, phase: phase, logID: logID, oldestOp: oldestOp, retainedSince: retainedSince, headOp: headOp, next: next, hasMore: hasMore,
                records: records, items: items, currentPageToken: currentPageToken)
        }
    }

    /// Smallest record envelope: no actor and an empty body.
    private static let metadataChangeRecordMinimumSize = 8 + 4 + 16 + 8 + 1 + 1 + 1 + 4
    /// Smallest item envelope: an empty body.
    private static let metadataItemMinimumSize = 1 + 4

    /// `[op:u64][ordinal:u32][checksum:u128][timestamp:u64][has_actor:u8][actor_user_id:u32][group:u8][kind:u8][body_len:u32][body]`
    static func metadataChangeRecord(from reader: inout ByteReader) throws -> MetadataChangeRecord {
        let op = try reader.readUInt64()
        let ordinal = try reader.readUInt32()
        let checksum = try reader.readUInt128()
        let timestamp = try reader.readTimestamp()
        let actorUserID = try reader.readOptionalUInt32()
        let group = try reader.readUInt8()
        let kind = try reader.readUInt8()
        let change = try MetadataChange.decode(group: group, kind: kind, body: try reader.readPrefixedBytes())
        return MetadataChangeRecord(op: op, ordinal: ordinal, checksum: checksum, timestamp: timestamp, actorUserID: actorUserID, change: change)
    }

    /// `[group:u8][body_len:u32][body]`
    static func metadataItem(from reader: inout ByteReader) throws -> MetadataCurrentItem {
        let group = try reader.readUInt8()
        return try MetadataCurrentItem.decode(group: group, body: try reader.readPrefixedBytes())
    }

    // MARK: Routing

    static let partitionRouteSize = 25

    /// One replica's route to a partition, the reply to `GetPartitionRoute`.
    struct PartitionRoute: Equatable {
        /// The context a request routed by the reply carries.
        let context: PartitionContext
        let view: UInt32
        let partitionsCount: UInt32
        /// The configured replica id of the partition primary, as
        /// `GetClusterMetadata` reports it, never a roster position.
        let primaryReplica: UInt8
        var configurationEpoch: UInt64 = 0
    }

    /// Decodes `[incarnation:8][metadata_op:8][view:4][partitions_count:4][primary_replica:1]`.
    /// A route names no consumer, so the context carries owner 0, as
    /// `PartitionRouteResponse::context` in the Rust protocol crate. A reply
    /// of any other length comes from a mismatched build.
    static func partitionRoute(_ body: ArraySlice<UInt8>, byEpoch: Bool = false) throws -> PartitionRoute {
        let size = byEpoch ? partitionRouteSize + 8 : partitionRouteSize
        guard body.count == size else {
            throw IggyError(.invalidCommand, context: "partition route is \(body.count) bytes, expected \(size)")
        }
        return try decode(body) { reader in
            let incarnation = try reader.readUInt64()
            let epoch = byEpoch ? try reader.readUInt64() : 0
            let context = PartitionContext(incarnation: incarnation, ownerGeneration: 0, metadataOp: try reader.readUInt64())
            let view = try reader.readUInt32()
            let partitionsCount = try reader.readUInt32()
            return PartitionRoute(
                context: context, view: view, partitionsCount: partitionsCount, primaryReplica: try reader.readUInt8(), configurationEpoch: epoch)
        }
    }

    /// The session a data connection binds to, as `SessionIdentity` in the
    /// Rust protocol crate.
    struct SessionIdentity: Equatable {
        let clientID: UInt128Value
        let session: UInt64
        let metadataWatermark: UInt64
    }

    // MARK: Messages

    /// Confirmations of a committed batch. An empty body means the batch was
    /// accepted with no offsets reported and decodes to an empty list, never
    /// to a zeroed entry a caller could mistake for a commit at offset 0.
    static func sendConfirmations(_ body: ArraySlice<UInt8>) throws -> SendMessagesResponse {
        if body.isEmpty {
            return SendMessagesResponse()
        }
        return try decode(body) { reader in
            let count = try reader.readUInt32()
            var confirmations: [SendConfirmation] = []
            for _ in 0..<count {
                confirmations.append(
                    SendConfirmation(
                        streamID: try reader.readUInt32(), topicID: try reader.readUInt32(), partitionID: try reader.readUInt32(),
                        baseOffset: try reader.readUInt64()))
            }
            guard reader.isAtEnd else {
                throw WireError.validation("send_messages response has \(reader.remaining) trailing bytes")
            }
            return SendMessagesResponse(confirmations: confirmations)
        }
    }

    /// `FETCH_SECTION_HEADER_SIZE`: one entry of the section table of a fetch reply.
    static let fetchSectionHeaderSize = 56

    /// `FetchMessagesResponse::head_size`: the section count and the table
    /// of `sections` entries, which come before the records.
    static func fetchHeadSize(_ sections: Int) -> Int {
        MemoryLayout<UInt32>.size + sections * fetchSectionHeaderSize
    }

    /// A fetch reply: `[sections_count:4]`, then per section
    /// `[partition_id:4][status:4][current_offset:8][messages_count:4][context:24][next_offset:8][records_len:4]`,
    /// then the records of every section in table order. As
    /// `FetchMessagesResponse::decode` checks, a section with an error holds
    /// no records, and the records fill the body exactly.
    static func fetchSections(_ body: ByteBuffer) throws -> [FetchSection] {
        let totalBytes = body.readableBytes
        guard totalBytes >= 4,
            let count = body.getInteger(at: body.readerIndex, endianness: .little, as: UInt32.self)
        else {
            throw WireError.truncated(offset: 0, need: 4, have: totalBytes).iggyError
        }
        guard count <= UInt32(Requests.maxPartitionsPerRequest), fetchHeadSize(Int(count)) <= totalBytes else {
            throw WireError.validation("a fetch reply of \(totalBytes) bytes cannot hold \(count) sections").iggyError
        }
        var sections: [FetchSection] = []
        var lengths: [UInt32] = []
        sections.reserveCapacity(Int(count))
        lengths.reserveCapacity(Int(count))
        var cursor = body.readerIndex + 4
        for _ in 0..<count {
            let partitionID = body.getInteger(at: cursor, endianness: .little, as: UInt32.self)!
            let status = body.getInteger(at: cursor + 4, endianness: .little, as: UInt32.self)!
            let currentOffset = body.getInteger(at: cursor + 8, endianness: .little, as: UInt64.self)!
            let messagesCount = body.getInteger(at: cursor + 16, endianness: .little, as: UInt32.self)!
            let incarnation = body.getInteger(at: cursor + 20, endianness: .little, as: UInt64.self)!
            let ownerGen = body.getInteger(at: cursor + 28, endianness: .little, as: UInt64.self)!
            let metadataOp = body.getInteger(at: cursor + 36, endianness: .little, as: UInt64.self)!
            let nextOffset = body.getInteger(at: cursor + 44, endianness: .little, as: UInt64.self)!
            let recordsLen = body.getInteger(at: cursor + 52, endianness: .little, as: UInt32.self)!
            cursor += fetchSectionHeaderSize
            sections.append(
                FetchSection(
                    partitionID: partitionID, status: status, currentOffset: currentOffset, messagesCount: messagesCount,
                    context: PartitionContext(incarnation: incarnation, ownerGeneration: ownerGen, metadataOp: metadataOp),
                    nextOffset: nextOffset, records: []))
            lengths.append(recordsLen)
        }
        let end = body.readerIndex + totalBytes
        for index in sections.indices {
            guard sections[index].status == 0 || lengths[index] == 0 else {
                throw WireError.validation("the section of partition \(sections[index].partitionID) has an error and records").iggyError
            }
            guard let length = Int(exactly: lengths[index]), length <= end - cursor else {
                throw WireError.validation("the records of partition \(sections[index].partitionID) run past the fetch reply").iggyError
            }
            if length > 0 {
                sections[index].recordsBuffer = body.getSlice(at: cursor, length: length)
                cursor += length
            }
        }
        guard cursor == end else {
            throw WireError.validation("a fetch reply has \(end - cursor) bytes after its records").iggyError
        }
        return sections
    }

    static func fetchSections(_ body: ArraySlice<UInt8>) throws -> [FetchSection] {
        try decode(body) { reader in
            let count = try reader.readUInt32()
            // Compared as `UInt32` so a hostile count never traps a 32-bit `Int`.
            guard count <= UInt32(Requests.maxPartitionsPerRequest), fetchHeadSize(Int(count)) <= body.count else {
                throw WireError.validation("a fetch reply of \(body.count) bytes cannot hold \(count) sections")
            }
            var sections: [FetchSection] = []
            var lengths: [UInt32] = []
            sections.reserveCapacity(Int(count))
            lengths.reserveCapacity(Int(count))
            for _ in 0..<count {
                sections.append(
                    FetchSection(
                        partitionID: try reader.readUInt32(), status: try reader.readUInt32(), currentOffset: try reader.readUInt64(),
                        messagesCount: try reader.readUInt32(), context: try PartitionContext.decode(from: &reader), nextOffset: try reader.readUInt64(),
                        records: []))
                lengths.append(try reader.readUInt32())
            }
            for index in sections.indices {
                guard sections[index].status == 0 || lengths[index] == 0 else {
                    throw WireError.validation("the section of partition \(sections[index].partitionID) has an error and records")
                }
                guard let length = Int(exactly: lengths[index]), length <= reader.remaining else {
                    throw WireError.validation("the records of partition \(sections[index].partitionID) run past the fetch reply")
                }
                sections[index].records = try reader.readBytes(length)
            }
            guard reader.isAtEnd else {
                throw WireError.validation("a fetch reply has \(reader.remaining) bytes after its records")
            }
            return sections
        }
    }

    static func polledMessages(_ body: ByteBuffer, verifyChecksums: Bool = false) throws -> PolledMessages {
        let totalBytes = body.readableBytes
        guard totalBytes >= 40 else {
            throw WireError.truncated(offset: 0, need: 40, have: totalBytes).iggyError
        }
        let base = body.readerIndex
        let partitionID = body.getInteger(at: base, endianness: .little, as: UInt32.self)!
        let currentOffset = body.getInteger(at: base + 4, endianness: .little, as: UInt64.self)!
        let count = body.getInteger(at: base + 12, endianness: .little, as: UInt32.self)!
        let incarnation = body.getInteger(at: base + 16, endianness: .little, as: UInt64.self)!
        let ownerGen = body.getInteger(at: base + 24, endianness: .little, as: UInt64.self)!
        let metadataOp = body.getInteger(at: base + 32, endianness: .little, as: UInt64.self)!
        let context = PartitionContext(incarnation: incarnation, ownerGeneration: ownerGen, metadataOp: metadataOp)
        let records = body.getSlice(at: base + 40, length: totalBytes - 40) ?? ByteBuffer()
        let messages: [IggyMessage]
        do {
            messages = try Batch.decodeMessages(records, expectedCount: count, verifyChecksums: verifyChecksums)
        } catch let error as WireError {
            throw error.iggyError
        }
        return PolledMessages(partitionID: partitionID, currentOffset: currentOffset, count: count, messages: messages, context: context)
    }

    static func polledMessages(_ body: ArraySlice<UInt8>, verifyChecksums: Bool = false) throws -> PolledMessages {
        try decode(body) { reader in
            let partitionID = try reader.readUInt32()
            let currentOffset = try reader.readUInt64()
            let count = try reader.readUInt32()
            let context = try PartitionContext.decode(from: &reader)
            let messages = try Batch.decodeMessages(reader.rest, expectedCount: count, verifyChecksums: verifyChecksums)
            return PolledMessages(partitionID: partitionID, currentOffset: currentOffset, count: count, messages: messages, context: context)
        }
    }

    /// The partition context of a poll reply. It comes before the messages,
    /// so a message that does not decode leaves it readable.
    static func polledContext(_ body: ArraySlice<UInt8>) throws -> PartitionContext {
        try decode(body) { reader in
            _ = try reader.readUInt32()
            _ = try reader.readUInt64()
            _ = try reader.readUInt32()
            return try PartitionContext.decode(from: &reader)
        }
    }
}
