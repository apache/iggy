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

import Testing

@testable import Iggy

/// Every decoder reads bytes the Rust response encoders produced for known
/// values, so a layout drift on either side fails here.
@Suite("Response decoders match the Rust golden vectors")
struct ResponseVectorTests {
    let golden = GoldenFixture.shared
    let createdAt = IggyTimestamp(microseconds: 1_710_000_000_000_000)
    /// `get_topic.rs` pins these bytes for its sample partition, so every SDK
    /// decodes the same entry.
    let pinnedPartition = [UInt8](
        hex: "01000000004cf1238e0100000200000063000000000000000004000000000000640000000000000017000000000000000000000000000000650000000000000003010304020104"
    )

    func body(_ name: String) -> ArraySlice<UInt8> {
        golden.bytes(name)[...]
    }

    /// The pinned partition's counters and context under `id`, then the two
    /// node lists.
    func partitionEntry(id: UInt32, members: [UInt8], inSyncMembers: [UInt8]) -> [UInt8] {
        var entry = Array(pinnedPartition.prefix(64))
        entry.replaceSubrange(0..<4, with: id.littleEndianBytes)
        entry.append(UInt8(members.count))
        entry += members
        entry.append(UInt8(inSyncMembers.count))
        entry += inSyncMembers
        return entry
    }

    func expectSampleTopic(_ topic: Topic, id: UInt32, name: String) {
        #expect(topic.id == id)
        #expect(topic.name == name)
        #expect(topic.createdAt == createdAt)
        #expect(topic.partitionsCount == 3)
        // The three settings the header used to carry come from the blocks.
        #expect(topic.messageExpiry == .after(.seconds(604_800)))
        #expect(topic.compressionAlgorithm == CompressionAlgorithm.none)
        #expect(topic.maxTopicSize == .unlimited)
        #expect(topic.sizeBytes == 4096)
        #expect(topic.messagesCount == 100)
        #expect(topic.options["durability"] == .explicit("persisted"))
        #expect(topic.options["message_expiry"] == .explicit(.uint64(604_800_000_000)))
        #expect(topic.options["segment_size"] == .explicit(.uint64(1_073_741_824)))
        #expect(topic.options["compression_algorithm"] == .derived("none"))
        #expect(topic.options["max_topic_size"] == .derived(.uint64(UInt64.max)))
    }

    @Test func streams() throws {
        let details = try Responses.streamDetails(body("response.get_stream"))
        #expect(details.id == 1)
        #expect(details.name == "my-stream")
        #expect(details.createdAt == createdAt)
        #expect(details.topicsCount == 2)
        #expect(details.sizeBytes == 2048)
        #expect(details.messagesCount == 200)
        #expect(details.options.values.allSatisfy { !$0.explicit })
        #expect(details.encryptionKeySource == .stream)
        #expect(details.encryptionKeyFingerprint == golden.vectors["stream_key.fingerprint"])
        #expect(details.encryptionKekFingerprints == ["39e4f0f95c3693c7", "d55d479829bc2936"])
        #expect(details.topics.count == 2)
        expectSampleTopic(details.topics[0], id: 1, name: "topic-a")
        expectSampleTopic(details.topics[1], id: 2, name: "topic-b")

        let streams = try Responses.page(body("response.get_streams"), item: Responses.stream(from:))
        #expect(streams.items.map(\.id) == [1, 2])
        #expect(streams.items.map(\.topicsCount) == [2, 0])
        #expect(streams.items.allSatisfy { $0.options == details.options && $0.encryptionKeySource == .stream })
        #expect(streams.next == PageCursor.id(2))
        // Every list reply is a page, so an empty body is malformed.
        #expect(throws: IggyError(.invalidCommand)) { try Responses.page([], item: Responses.stream(from:)) }
    }

    @Test func topics() throws {
        let details = try Responses.topicDetails(body("response.get_topic"))
        expectSampleTopic(
            Topic(
                id: details.id, createdAt: details.createdAt, name: details.name, sizeBytes: details.sizeBytes, messagesCount: details.messagesCount,
                partitionsCount: details.partitionsCount, options: details.options), id: 1, name: "my-topic")
        #expect(details.messageExpiry == .after(.seconds(604_800)))
        #expect(details.maxTopicSize == .unlimited)
        #expect(details.partitions.map(\.id) == [0, 1, 2])
        #expect(details.partitions[0].currentOffset == 99)
        #expect(details.partitions[0].segmentsCount == 2)
        #expect(details.partitions[2].messagesCount == 8)
        #expect(details.partitions.map(\.context) == [.empty, .empty, .empty])
        #expect(details.partitions.map(\.members) == [[0, 1, 2], [1, 2, 0], [2, 0, 1]])
        #expect(details.partitions.map(\.inSyncMembers) == [[0, 1], [], [2]])

        // The last partition ends with its context and then its node lists,
        // [2, 0, 1] and [2], which take six bytes.
        var fenced = golden.bytes("response.get_topic")
        let context = PartitionContext(incarnation: 17, ownerGeneration: 9, metadataOp: 52)
        let contextEnd = fenced.count - 6
        fenced.replaceSubrange(contextEnd - 24..<contextEnd, with: golden.bytes("partition.context"))
        let fencedPartitions = try Responses.topicDetails(fenced[...]).partitions
        #expect(fencedPartitions.map(\.context) == [.empty, .empty, context])
        #expect(fencedPartitions[2].messagesCount == 8)
        #expect(fencedPartitions[2].members == [2, 0, 1])

        let topics = try Responses.page(body("response.get_topics"), item: Responses.topic(from:))
        #expect(topics.items.map(\.name) == ["events", "logs"])
        #expect(topics.next == PageCursor.created(at: createdAt.microseconds, id: 2))
        #expect(try Responses.page(body("response.get_topics.empty"), item: Responses.topic(from:)) == Page(items: [], next: nil))

        let partitions = try Responses.page(body("response.get_partitions"), item: Responses.partition(from:))
        #expect(partitions.items == details.partitions)
        #expect(partitions.next == PageCursor.id(2))
    }

    @Test func partitionNodeLists() throws {
        #expect(pinnedPartition.count == 71)
        var reader = ByteReader(pinnedPartition)
        let partition = try Responses.partition(from: &reader)
        #expect(reader.isAtEnd)
        #expect(partition.id == 1)
        #expect(partition.createdAt == IggyTimestamp(microseconds: 1_710_000_000_000))
        #expect(partition.segmentsCount == 2)
        #expect(partition.currentOffset == 99)
        #expect(partition.sizeBytes == 1024)
        #expect(partition.messagesCount == 100)
        #expect(partition.context == PartitionContext(incarnation: 23, ownerGeneration: 0, metadataOp: 101))
        #expect(partition.members == [1, 3, 4])
        #expect(partition.inSyncMembers == [1, 4])

        let unlisted = partitionEntry(id: 1, members: [], inSyncMembers: [])
        #expect(unlisted.count == 66)
        var unlistedReader = ByteReader(unlisted)
        let bare = try Responses.partition(from: &unlistedReader)
        #expect(unlistedReader.isAtEnd)
        #expect(bare.context == partition.context)
        #expect(bare.members.isEmpty)
        #expect(bare.inSyncMembers.isEmpty)

        for length in 0..<pinnedPartition.count {
            var truncated = ByteReader(Array(pinnedPartition.prefix(length)))
            #expect(throws: WireError.self, "\(length)") { try Responses.partition(from: &truncated) }
        }
    }

    @Test func topicPartitionsAdvanceByTheirOwnLength() throws {
        let entries = [
            partitionEntry(id: 0, members: [0, 1, 2], inSyncMembers: [0, 1, 2]),
            partitionEntry(id: 1, members: [], inSyncMembers: []),
            partitionEntry(id: 2, members: [1, 3, 4], inSyncMembers: [1, 4]),
        ]
        #expect(entries.map(\.count) == [72, 66, 71])
        let topic = golden.bytes("response.topic_header") + entries.joined()
        let partitions = try Responses.topicDetails(topic[...]).partitions
        #expect(partitions.map(\.id) == [0, 1, 2])
        #expect(partitions.map(\.members) == [[0, 1, 2], [], [1, 3, 4]])
        #expect(partitions.map(\.inSyncMembers) == [[0, 1, 2], [], [1, 4]])
        #expect(partitions.allSatisfy { $0.messagesCount == 100 && $0.context.metadataOp == 101 })
        #expect(throws: IggyError(.invalidCommand)) { try Responses.topicDetails(topic.dropLast()) }
    }

    @Test func consumerGroups() throws {
        let details = try Responses.consumerGroupDetails(body("response.consumer_group_details"))
        #expect(details.id == 1)
        #expect(details.name == "my-group")
        #expect(details.partitionsCount == 6)
        #expect(details.members.map(\.partitions) == [[0, 1, 2], [3, 4, 5]])

        let groups = try Responses.page(body("response.get_consumer_groups"), item: Responses.consumerGroup(from:))
        #expect(groups.items.map(\.name) == ["group-a", "group-b"])
        #expect(groups.items.map(\.membersCount) == [2, 0])
        #expect(groups.next == nil)

        let assignment = try Responses.consumerGroupAssignment(body("response.sync_consumer_group"))
        #expect(assignment == ConsumerGroupAssignment(generation: 7, partitions: [0, 2, 4]))
    }

    @Test func fetchSections() throws {
        let sections = try Responses.fetchSections(body("response.fetch_messages"))
        #expect(sections.map(\.partitionID) == [1, 2])
        let read = sections[0]
        #expect(read.error == nil)
        #expect(read.currentOffset == 41)
        #expect(read.nextOffset == 42)
        #expect(read.firstOffset == 41)
        #expect(read.context == PartitionContext(incarnation: 3, ownerGeneration: 9, metadataOp: 12))
        let polled = try read.decode()
        #expect(polled.partitionID == 1)
        #expect(polled.context == read.context)
        #expect(polled.messages.map(\.offset) == [41])
        #expect(polled.messages.map(\.payloadString) == ["hello"])
        let refused = sections[1]
        #expect(refused.error == IggyError(.notPrimary))
        #expect(refused.records.isEmpty)
        #expect(refused.firstOffset == nil)
        #expect(throws: IggyError(.notPrimary)) { try refused.decode() }
        #expect(try Responses.fetchSections(FakeVSRServer.fetchedBody([])[...]).isEmpty)
    }

    /// The decoder refuses each table that `FetchMessagesResponse::decode`
    /// refuses in Rust.
    @Test func fetchReplyValidation() throws {
        let reply = golden.bytes("response.fetch_messages")
        let statusOfFirst = 8
        let recordsLengthOfSecond = 4 + Responses.fetchSectionHeaderSize + 52
        var tooMany = reply
        tooMany.replaceSubrange(0..<4, with: UInt32(1001).littleEndianBytes)
        var tableTooLong = reply
        tableTooLong.replaceSubrange(0..<4, with: UInt32(8).littleEndianBytes)
        var errorWithRecords = reply
        errorWithRecords.replaceSubrange(statusOfFirst..<statusOfFirst + 4, with: IggyErrorCode.notPrimary.rawValue.littleEndianBytes)
        var recordsPastTheBody = reply
        recordsPastTheBody.replaceSubrange(recordsLengthOfSecond..<recordsLengthOfSecond + 4, with: UInt32(1).littleEndianBytes)
        for hostile in [[0, 0, 0], tooMany, tableTooLong, errorWithRecords, recordsPastTheBody, Array(reply.dropLast()), reply + [0]] {
            #expect(throws: IggyError(.invalidCommand)) { try Responses.fetchSections(hostile[...]) }
        }
    }

    @Test func consumerOffset() throws {
        let offset = try Responses.consumerOffset(body("response.consumer_offset"))
        #expect(offset == ConsumerOffsetInfo(partitionID: 1, currentOffset: 1000, storedOffset: 500))
    }

    @Test func clients() throws {
        let details = try Responses.clientDetails(body("response.client_details"))
        #expect(details.clientID == 1)
        #expect(details.userID == 10)
        #expect(details.transport == "TCP")
        #expect(details.address == "127.0.0.1:8080")
        #expect(details.consumerGroups == [ConsumerGroupInfo(streamID: 1, topicID: 2, groupID: 3), ConsumerGroupInfo(streamID: 4, topicID: 5, groupID: 6)])

        let anonymous = try Responses.clientDetails(body("response.client_details.no_user"))
        #expect(anonymous.userID == nil)
        #expect(anonymous.consumerGroups.isEmpty)

        let clients = try Responses.clients(body("response.get_clients"))
        #expect(clients.map(\.clientID) == [1, 2])
        #expect(clients.map(\.transport) == ["TCP", "QUIC"])

        let transportOffset = 8
        var overIPC = golden.bytes("response.client_details")
        overIPC[transportOffset] = 5
        let ipcClient = try Responses.clientDetails(overIPC[...])
        #expect(ipcClient.transport == "IPC")
    }

    @Test func users() throws {
        let details = try Responses.userDetails(body("response.user_details"))
        #expect(details.id == 1)
        #expect(details.username == "admin")
        #expect(details.status == .active)
        let permissions = try #require(details.permissions)
        #expect(permissions.global.manageServers)
        #expect(!permissions.global.manageUsers)
        #expect(permissions.streams[1]?.topics[10]?.sendMessages == true)
        #expect(permissions.streams[1]?.topics[20]?.manageTopic == false)
        #expect(permissions.streams[2]?.manageTopics == true)
        #expect(permissions.streams[2]?.topics.isEmpty == true)

        let plain = try Responses.userDetails(body("response.user_details.no_permissions"))
        #expect(plain.permissions == nil)

        let users = try Responses.page(body("response.get_users"), item: Responses.user(from:))
        #expect(users.items.map(\.username) == ["admin", "alice"])
        #expect(users.items.map(\.status) == [.active, .inactive])
        #expect(users.items.allSatisfy { $0.options.isEmpty })
        #expect(users.next == nil)
    }

    @Test func loginAndIdentity() throws {
        let login = try Responses.loginRegister(body("response.login_register"))
        #expect(login.userID == 42)
        #expect(login.session == 100)
        #expect(login.serverProtocolVersion.packed == golden.protocolVersion)
        #expect(login.serverVersion == "0.11.0")
        #expect(try Responses.identity(body("response.identity")) == IdentityInfo(userID: 42))
    }

    @Test func personalAccessTokens() throws {
        #expect(try Responses.rawPersonalAccessToken(body("response.raw_personal_access_token")).token == "raw-secret-token-value")
        let tokens = try Responses.personalAccessTokens(body("response.get_personal_access_tokens"))
        #expect(
            tokens == [
                PersonalAccessTokenInfo(name: "token-a", expiresAt: createdAt),
                PersonalAccessTokenInfo(name: "token-b", expiresAt: nil),
            ])
    }

    @Test func stats() throws {
        let stats = try Responses.stats(body("response.stats"))
        #expect(stats.processID == 1234)
        #expect(stats.cpuUsage == 25.5)
        #expect(stats.totalCPUUsage == 50)
        #expect(stats.memoryUsage == 1_073_741_824)
        #expect(stats.runTime == .seconds(0.0036))
        #expect(stats.startTime == createdAt)
        #expect(stats.messagesCount == 50_000)
        #expect(stats.hostname == "node-1")
        #expect(stats.osName == "Linux")
        #expect(stats.kernelVersion == "6.1.0")
        #expect(stats.iggyServerVersion == "0.11.0")
        #expect(stats.iggyServerSemver == 11_264)
        #expect(stats.cacheMetrics.count == 1)
        #expect(stats.cacheMetrics[0].hits == 1000)
        #expect(stats.threadsCount == 16)
        #expect(stats.openFilesCount == 128)
        #expect(stats.openFilesLimit == 10_240)
        // A server predating the open-files tail ends the reply after the
        // disk fields; a partial tail is a decode error.
        let legacy = try Responses.stats(body("response.stats").dropLast(16)[...])
        #expect(legacy.totalDiskSpace == stats.totalDiskSpace)
        #expect(legacy.openFilesCount == 0 && legacy.openFilesLimit == 0)
        #expect(throws: IggyError.self) { try Responses.stats(body("response.stats").dropLast(8)[...]) }
        #expect(stats.totalDiskSpace == 512_110_190_592)
    }

    @Test func routes() async throws {
        let route = try Responses.partitionRoute(body("response.partition_route"))
        #expect(route.context == PartitionContext(incarnation: 7, ownerGeneration: 0, metadataOp: 10))
        // The view and the partition count sit between the context and the
        // primary.
        #expect(route.primaryReplica == 2)
        // A route of any other length comes from a mismatched build.
        await expectCode(.invalidCommand) { _ = try Responses.partitionRoute(body("response.partition_route") + [0]) }
    }

    @Test func clusterMetadata() throws {
        let metadata = try Responses.clusterMetadata(body("response.cluster_metadata"))
        #expect(metadata.name == "prod-cluster")
        #expect(metadata.nodes.count == 2)
        #expect(metadata.nodes[0].replicaID == 0)
        #expect(metadata.nodes[0].role == .leader)
        #expect(metadata.nodes[0].status == .healthy)
        #expect(metadata.nodes[0].tcpAddress == "10.0.0.1:8090")
        #expect(metadata.nodes[1].replicaID == 1)
        #expect(metadata.nodes[1].role == .follower)
        #expect(metadata.nodes[1].status == .unreachable)
        #expect(metadata.nodes[1].tcpAddress == "[fd00::2]:8091")
        #expect(metadata.nodes[1].endpoints.quic == 0)
    }

    @Test func clusterMetadataWithoutFreshPeerEvidence() throws {
        var bytes = Array(body("response.cluster_metadata"))
        bytes[bytes.count - 1] = 5
        let metadata = try Responses.clusterMetadata(bytes[...])
        #expect(metadata.nodes[1].status == .unknown)
        bytes[bytes.count - 1] = 6
        #expect(throws: IggyError.self) { try Responses.clusterMetadata(bytes[...]) }
    }

    @Test func clusterIdentity() throws {
        let identity = try Responses.clusterIdentity(body("response.cluster_identity"))
        let uid = ClusterUID(UInt128Value(low: UInt64.max - 2, high: UInt64.max))
        #expect(identity == ClusterIdentity(name: "prod-cluster", geoOrigin: "dc-a", clusterUID: uid))
        // An empty origin and a cleared marker read as nil. The uid bytes
        // stay on the wire, as zeros.
        let unset = try Responses.clusterIdentity(body("response.cluster_identity.unset"))
        #expect(unset == ClusterIdentity(name: "prod-cluster", geoOrigin: nil, clusterUID: nil))

        // `get_cluster_identity.rs` pins these bytes, so every SDK decodes
        // the same reply.
        let pinned: [UInt8] = [1, 0, 0, 0, 0x63, 2, 0, 0, 0, 0x64, 0x63, 1, 2, 1] + [UInt8](repeating: 0, count: 14)
        #expect(pinned.count == 28)
        let decoded = try Responses.clusterIdentity(pinned[...])
        #expect(decoded == ClusterIdentity(name: "c", geoOrigin: "dc", clusterUID: ClusterUID(UInt128Value(0x0102))))

        var unknownMarker = pinned
        unknownMarker[11] = 2
        #expect(throws: IggyError(.invalidCommand)) { try Responses.clusterIdentity(unknownMarker[...]) }
        for end in 0..<pinned.count {
            #expect(throws: IggyError(.invalidCommand), "\(end)") { try Responses.clusterIdentity(pinned[..<end]) }
        }
    }

    /// A cluster uid reads and prints as exactly 32 hex characters, lowercase
    /// when printed, as the Rust crate renders `ClusterUid`.
    @Test func clusterUIDTextIsThirtyTwoHexCharacters() {
        let small = ClusterUID(UInt128Value(0x0102))
        let large = ClusterUID(UInt128Value(low: UInt64.max - 2, high: UInt64.max))
        #expect(small.description == "00000000000000000000000000000102")
        #expect(large.description == "fffffffffffffffffffffffffffffffd")
        #expect(ClusterUID(UInt128Value(low: 0, high: 1)).description == "00000000000000010000000000000000")
        #expect(ClusterUID(UInt128Value.zero).description == String(repeating: "0", count: 32))
        for uid in [small, large] {
            #expect(ClusterUID(uid.description) == uid)
        }
        #expect(ClusterUID("FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFD") == large)
        let refused = [
            "", "7", "0000000000000000000000000000010", "000000000000000000000000000001020", "+0000000000000000000000000000102",
            "-0000000000000000000000000000102", "0x000000000000000000000000000102", "0000000000000000000000000000010g",
            " 0000000000000000000000000000102",
        ]
        for text in refused {
            #expect(ClusterUID(text) == nil, "\(text)")
        }
    }

    @Test func optionSpecs() throws {
        let specs = try Responses.optionSpecs(body("response.describe_options"))
        #expect(specs.map(\.key) == ["segment_size", "durability", "message_expiry", "encryption_key"])
        #expect(specs.map(\.flags) == [[], [], [.updatable, .resettable], [.secret, .critical]])
        #expect(specs[3].kind == .raw)
        #expect(specs[3].defaultValue.isEmpty)
        #expect(specs[0].kind == .uint64)
        #expect(specs[0].defaultValue == UInt64(1_073_741_824).littleEndianBytes)
        #expect(specs[0].description == "Segment size")
        #expect(specs[1].kind == .string)
        #expect(specs[1].defaultValue == Array("replicated".utf8))
        #expect(specs[1].description.isEmpty)
    }

    @Test func metadataChanges() throws {
        let page = try Responses.metadataChanges(body("response.get_metadata_changes"))
        let cursor = MetadataChangeCursor(
            logID: UInt128Value(0x0d4b_8f2a_6e1c_93d7), op: 4187, checksum: UInt128Value(0xf2a4_c6e8_b0d1_f359), ordinal: 1)
        #expect(page.status == .ok)
        #expect(page.phase == .changes)
        #expect(page.logID == cursor.logID)
        #expect(page.oldestOp == 3871)
        #expect(page.retainedSince == .zero)
        #expect(page.headOp == 4190)
        #expect(page.next == cursor)
        #expect(page.hasMore == false)
        #expect(page.items.isEmpty)
        #expect(page.currentPageToken == nil)
        #expect(
            page.records == [
                MetadataChangeRecord(
                    op: 4121, ordinal: 0, checksum: UInt128Value(0xa5c1_f703_8b9e_3d65), timestamp: IggyTimestamp(microseconds: 1_760_356_800_004_121),
                    actorUserID: 0,
                    change: .streamCreated(
                        MetadataStreamChange(
                            streamID: 3, streamCreatedOp: 4121, createdAt: IggyTimestamp(microseconds: 1_760_356_800_123_456), name: "telemetry",
                            options: .readable([:]))))
            ])
    }

    @Test func sendConfirmations() throws {
        let response = try Responses.sendConfirmations(body("response.send_messages"))
        #expect(
            response.confirmations == [
                SendConfirmation(streamID: 1, topicID: 2, partitionID: 3, baseOffset: 4),
                SendConfirmation(streamID: 1, topicID: 2, partitionID: 0, baseOffset: 42),
            ])
        #expect(try Responses.sendConfirmations(body("response.send_messages.empty")).confirmations.isEmpty)
        #expect(try Responses.sendConfirmations([]).confirmations.isEmpty)
        #expect(throws: IggyError.self) {
            try Responses.sendConfirmations(golden.bytes("response.send_messages")[...] + [0xFF])
        }
    }

    @Test func polledMessages() throws {
        let polled = try Responses.polledMessages(body("response.poll_messages"), verifyChecksums: true)
        #expect(polled.partitionID == 7)
        #expect(polled.currentOffset == 102)
        #expect(polled.count == 3)
        #expect(polled.messages.count == 3)
        #expect(polled.messages.map(\.id) == [11, 12, 13])
        #expect(polled.messages.map(\.offset) == [100, 101, 102])
        #expect(polled.messages.map(\.timestamp.microseconds) == [5_000, 5_000, 6_000])
        #expect(polled.messages.map(\.originTimestamp.microseconds) == [1_000, 1_010, 2_000])
        #expect(polled.messages.map(\.payloadString) == ["a", "b", "c"])
        #expect(polled.messages[1].userHeaders == ["k": "v"])
        #expect(polled.messages[0].userHeaders == nil)

        #expect(polled.context == .empty)

        // The context closes the 40-byte prefix, after the message count.
        var fenced = golden.bytes("response.poll_messages")
        fenced.replaceSubrange(16..<40, with: golden.bytes("partition.context"))
        let fencedPoll = try Responses.polledMessages(fenced[...], verifyChecksums: true)
        #expect(fencedPoll.context == PartitionContext(incarnation: 17, ownerGeneration: 9, metadataOp: 52))
        #expect(fencedPoll.messages.map(\.id) == [11, 12, 13])

        let empty = try Responses.polledMessages(body("response.poll_messages.empty"))
        #expect(empty.messages.isEmpty)

        // A batch of an idempotent producer carries it in the header, under the checksum.
        let produced = try Responses.polledMessages(body("response.poll_messages.producer"), verifyChecksums: true)
        #expect(produced.messages.map(\.id) == [21])
        #expect(produced.messages.map(\.payloadString) == ["k"])
        let producedHeader = try Batch.Header.decode(golden.bytes("response.poll_messages.producer")[40...])
        #expect(producedHeader.producer == Batch.Producer(producerID: 4_000, epoch: 3, baseSequence: 17))

        var corrupted = golden.bytes("response.poll_messages")
        corrupted[corrupted.count - 1] ^= 0xFF
        #expect(throws: IggyError.self) {
            try Responses.polledMessages(corrupted[...], verifyChecksums: true)
        }
        var truncated = golden.bytes("response.poll_messages")
        truncated.removeLast()
        #expect(throws: IggyError.self) {
            try Responses.polledMessages(truncated[...])
        }
    }

    /// The batch header sits after the 40-byte poll prefix; `batch_length`
    /// is at +32 and `message_count` at +48 inside it.
    @Test func polledMessagesRejectHostileBatchHeaders() throws {
        let batchStart = 40
        var hostileLength = golden.bytes("response.poll_messages")
        hostileLength.replaceSubrange(batchStart + 32..<batchStart + 40, with: UInt64(Int.max).littleEndianBytes)
        // A length near `Int.max` must be an error, never an overflow trap.
        #expect(throws: IggyError.self) { try Responses.polledMessages(hostileLength[...]) }

        var wrongCount = golden.bytes("response.poll_messages")
        wrongCount.replaceSubrange(batchStart + 48..<batchStart + 52, with: UInt32(1).littleEndianBytes)
        // The frames must tile `message_count` on the layout-only path too.
        #expect(throws: IggyError.self) { try Responses.polledMessages(wrongCount[...]) }
        #expect(throws: IggyError.self) { try Responses.polledMessages(wrongCount[...], verifyChecksums: true) }

        // `user_headers_length` is at +32 and `payload_length` at +36 inside
        // the first frame. Neither may trap while the error is built.
        let frameStart = batchStart + Batch.headerSize
        for lengthOffset in [32, 36] {
            var hostileFrame = golden.bytes("response.poll_messages")
            hostileFrame.replaceSubrange(frameStart + lengthOffset..<frameStart + lengthOffset + 4, with: UInt32.max.littleEndianBytes)
            #expect(throws: IggyError.self) { try Responses.polledMessages(hostileFrame[...]) }
        }
    }

    /// The count in the reply prefix, at +12, must match what the batches hold.
    @Test func polledMessagesRejectACountTheBatchesDoNotHold() throws {
        var noBatches = golden.bytes("response.poll_messages.empty")
        noBatches.replaceSubrange(12..<16, with: UInt32(1).littleEndianBytes)
        #expect(throws: IggyError.self) { try Responses.polledMessages(noBatches[...]) }

        for declared: UInt32 in [0, 2, 4, .max] {
            var mismatched = golden.bytes("response.poll_messages")
            mismatched.replaceSubrange(12..<16, with: declared.littleEndianBytes)
            #expect(throws: IggyError.self) { try Responses.polledMessages(mismatched[...]) }
            #expect(throws: IggyError.self) { try Responses.polledMessages(mismatched[...], verifyChecksums: true) }
        }
    }

    @Test func sendBatchRoundTripsThroughThePollDecoder() throws {
        let sent = golden.bytes("request.send_messages")
        let metadataLength = Int(UInt32(littleEndianBytes: sent[0..<4]))
        let batch = sent[(4 + metadataLength)...]
        let messages = try Batch.decodeMessages(batch, expectedCount: 3, verifyChecksums: true)
        #expect(messages.map(\.payloadString) == ["first", "second", ""])
        #expect(messages[1].userHeaders?["attempt"] == .uint32(3))
        #expect(messages[2].id == UInt128Value(low: 3, high: 0xDEAD_BEEF_0000_0000))
    }
}
