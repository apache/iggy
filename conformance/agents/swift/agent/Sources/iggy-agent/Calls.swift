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
import Iggy

// The methods of the agent: read the arguments, call the SDK, and return the
// canonical form of the result. A method name is the Rust SDK method name.

extension Agent {
    /// Calls a method of an entity of the test `test`. The task of a started
    /// call can get the actor only after its cancel or after a reset, so the
    /// call checks both before it looks up the entity. The answer of a poll
    /// carries its batch, which the caller keeps when it answers.
    func call(_ entity: String, _ method: String, _ raw: JSON?, saveAs: String?, test: UInt64) async -> Answer {
        var polled: Polled?
        do {
            try checkCurrent(test)
            let result = try await invoke(entity, method, raw, saveAs: saveAs, test: test, polled: &polled)
            return Answer(reply: .result(result), polled: polled)
        } catch {
            return Answer(reply: Reply(error), polled: nil)
        }
    }

    private func invoke(
        _ entity: String, _ method: String, _ raw: JSON?, saveAs: String?, test: UInt64, polled: inout Polled?
    ) async throws -> JSON {
        var args = try Arguments(raw)
        if method == "next" {
            try args.finish()
            return try await next(entity)
        }
        guard let client = clients[entity] else {
            throw Fault("no client \(entity)")
        }
        switch method {
        case "connect":
            try args.finish()
            try await client.connect()
            return .null
        case "disconnect":
            try args.finish()
            await client.disconnect()
            return .null
        case "ping":
            try args.finish()
            try await client.ping()
            return .null
        case "login_user":
            let username: String = try args.required("username")
            let password: String = try args.required("password")
            try args.finish()
            let identity = try await client.login(username: username, password: password)
            return .object(["user_id": JSON(identity.userID)])
        case "logout_user":
            try args.finish()
            try await client.logout()
            return .null
        case "get_stream":
            let streamID: Identifier = try args.required("stream_id")
            try args.finish()
            return try await client.getStream(streamID)?.canonical() ?? .null
        case "get_streams":
            try args.finish()
            return .array(try await client.getStreams().map { try $0.canonical() })
        case "get_streams_page":
            let query = try args.namedPageQuery()
            try args.finish()
            return try await client.getStreamsPage(query).canonical { try $0.canonical() }
        case "create_stream":
            let name: String = try args.required("name")
            let key: HexBytes? = try args.optional("encryption_key_hex")
            try args.finish()
            let options = StreamCreateOptions(encryptionKey: key.map { Data($0.bytes) })
            return try await client.createStream(name: name, options: options).canonical()
        case "update_stream":
            let streamID: Identifier = try args.required("stream_id")
            let name: String? = try args.optional("name")
            let reset: [String] = try args.optional("reset") ?? []
            try args.finish()
            try await client.updateStream(streamID, options: StreamUpdateOptions(name: name, rawReset: Set(reset)))
            return .null
        case "delete_stream":
            let streamID: Identifier = try args.required("stream_id")
            try args.finish()
            try await client.deleteStream(streamID)
            return .null
        case "get_topic":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            try args.finish()
            return try await client.getTopic(streamID: streamID, topicID: topicID)?.canonical() ?? .null
        case "get_topics":
            let streamID: Identifier = try args.required("stream_id")
            try args.finish()
            return .array(try await client.getTopics(streamID: streamID).map { try $0.canonical() })
        case "get_topics_page":
            let streamID: Identifier = try args.required("stream_id")
            let query = try args.namedPageQuery()
            try args.finish()
            return try await client.getTopicsPage(streamID: streamID, query: query).canonical { try $0.canonical() }
        case "create_topic":
            let streamID: Identifier = try args.required("stream_id")
            let name: String = try args.required("name")
            var options = TopicCreateOptions()
            options.partitionsCount = try args.optional("partitions_count")
            options.messageExpiry = try args.optional("message_expiry")
            options.maxTopicSize = try args.optional("max_topic_size")
            try args.finish()
            return try await client.createTopic(streamID: streamID, name: name, options: options).canonical()
        case "update_topic":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            var options = TopicUpdateOptions()
            options.name = try args.optional("name")
            options.messageExpiry = try args.optional("message_expiry")
            options.maxTopicSize = try args.optional("max_topic_size")
            options.rawReset = Set(try args.optional("reset") ?? [String]())
            try args.finish()
            try await client.updateTopic(streamID: streamID, topicID: topicID, options: options)
            return .null
        case "delete_topic":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            try args.finish()
            try await client.deleteTopic(streamID: streamID, topicID: topicID)
            return .null
        case "create_partitions":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let partitionsCount: UInt32 = try args.required("partitions_count")
            try args.finish()
            try await client.createPartitions(streamID: streamID, topicID: topicID, count: partitionsCount)
            return .null
        case "delete_partitions":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let partitionsCount: UInt32 = try args.required("partitions_count")
            try args.finish()
            try await client.deletePartitions(streamID: streamID, topicID: topicID, count: partitionsCount)
            return .null
        case "delete_segments":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let partitionID: UInt32 = try args.required("partition_id")
            let segmentsCount: UInt32 = try args.required("segments_count")
            try args.finish()
            try await client.deleteSegments(streamID: streamID, topicID: topicID, partitionID: partitionID, count: segmentsCount)
            return .null
        case "get_partitions_page":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let query = try args.pageQuery()
            try args.finish()
            return try await client.getPartitionsPage(streamID: streamID, topicID: topicID, query: query).canonical { $0.canonical() }
        case "send_messages":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let partitioning: Partitioning = try args.required("partitioning")
            var messages: [IggyMessage] = try args.required("messages")
            try args.finish()
            try await client.sendMessages(streamID: streamID, topicID: topicID, partitioning: partitioning, messages: &messages)
            return .null
        case "poll_messages":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let partitionID: UInt32 = try args.required("partition_id")
            let consumer: Consumer = try args.optional("consumer") ?? .default
            let strategy: PollingStrategy = try args.required("strategy")
            var options = PollOptions(count: try args.required("count"), commit: try args.optional("commit") ?? .manual)
            options.maxWait = try milliseconds(args.optional("max_wait_ms"))
            options.minCount = try args.optional("min_count") ?? 1
            try args.finish()
            let batch = try await client.pollMessages(
                streamID: streamID, topicID: topicID, partitionID: partitionID, consumer: consumer, strategy: strategy, options: options)
            let result = try batch.canonical()
            try checkCurrent(test)
            polled = Polled(entity: entity, client: client, batch: batch)
            return result
        case "create_consumer_group":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let name: String = try args.required("name")
            try args.finish()
            return try await client.createConsumerGroup(streamID: streamID, topicID: topicID, name: name).canonical()
        case "get_consumer_group":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let groupID: Identifier = try args.required("group_id")
            try args.finish()
            return try await client.getConsumerGroup(streamID: streamID, topicID: topicID, groupID: groupID)?.canonical() ?? .null
        case "delete_consumer_group":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let groupID: Identifier = try args.required("group_id")
            try args.finish()
            try await client.deleteConsumerGroup(streamID: streamID, topicID: topicID, groupID: groupID)
            return .null
        case "store_consumer_offset":
            let consumer: Consumer = try args.required("consumer")
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let partitionID: UInt32 = try args.required("partition_id")
            let offset: UInt64 = try args.required("offset")
            try args.finish()
            try await client.storeConsumerOffset(consumer: consumer, streamID: streamID, topicID: topicID, partitionID: partitionID, offset: offset)
            return .null
        case "get_consumer_offset":
            let consumer: Consumer = try args.required("consumer")
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let partitionID: UInt32 = try args.required("partition_id")
            try args.finish()
            return try await client.getConsumerOffset(consumer: consumer, streamID: streamID, topicID: topicID, partitionID: partitionID)?.canonical() ?? .null
        case "delete_consumer_offset":
            let consumer: Consumer = try args.required("consumer")
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let partitionID: UInt32 = try args.required("partition_id")
            try args.finish()
            try await client.deleteConsumerOffset(consumer: consumer, streamID: streamID, topicID: topicID, partitionID: partitionID)
            return .null
        case "store_consumer_position":
            let consumer: Consumer = try args.required("consumer")
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let position: CheckpointArgument = try args.required("checkpoint")
            try args.finish()
            let checkpoint = try polledCheckpoint(position, of: entity)
            try await client.storeConsumerPosition(consumer: consumer, streamID: streamID, topicID: topicID, checkpoint: checkpoint)
            return .null
        case "delete_consumer_position":
            let consumer: Consumer = try args.required("consumer")
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let position: CheckpointArgument = try args.required("checkpoint")
            try args.finish()
            let checkpoint = try polledCheckpoint(position, of: entity)
            try await client.deleteConsumerPosition(consumer: consumer, streamID: streamID, topicID: topicID, checkpoint: checkpoint)
            return .null
        case "get_consumer_groups":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            try args.finish()
            return .array(try await client.getConsumerGroups(streamID: streamID, topicID: topicID).map { $0.canonical() })
        case "get_consumer_groups_page":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let query = try args.namedPageQuery()
            try args.finish()
            return try await client.getConsumerGroupsPage(streamID: streamID, topicID: topicID, query: query).canonical { $0.canonical() }
        case "join_consumer_group":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let groupID: Identifier = try args.required("group_id")
            try args.finish()
            try await client.joinConsumerGroup(streamID: streamID, topicID: topicID, groupID: groupID)
            return .null
        case "leave_consumer_group":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let groupID: Identifier = try args.required("group_id")
            try args.finish()
            try await client.leaveConsumerGroup(streamID: streamID, topicID: topicID, groupID: groupID)
            return .null
        case "build_reader":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let consumer: Consumer = try args.optional("consumer") ?? .default
            // The Rust reader never creates its group, so a missing group
            // fails the build.
            var configuration = ReaderConfiguration(partitions: try args.optional("partitions"), createConsumerGroupIfNotExists: false)
            configuration.start = try args.optional("start") ?? configuration.start
            configuration.options = PollOptions(
                maxWait: try milliseconds(args.optional("max_wait_ms")), commit: try args.optional("commit") ?? .manual)
            try args.finish()
            guard let saveAs else {
                throw Fault("build_reader needs save_as")
            }
            let reader = try await client.reader(streamID: streamID, topicID: topicID, consumer: consumer, configuration: configuration)
            do {
                try checkCurrent(test)
            } catch {
                try? await reader.close()
                throw error
            }
            readers[saveAs] = reader
            return .null
        case "build_consumer":
            let streamID: Identifier = try args.required("stream_id")
            let topicID: Identifier = try args.required("topic_id")
            let group: String = try args.required("group")
            var options = PollOptions(maxWait: try milliseconds(args.optional("max_wait_ms")), commit: try args.optional("commit") ?? .manual)
            options.count = try args.optional("count") ?? options.count
            try args.finish()
            guard let saveAs else {
                throw Fault("build_consumer needs save_as")
            }
            let consumer = try client.consumerGroup(
                name: group, streamID: streamID, topicID: topicID,
                configuration: ConsumerConfiguration(pollOptions: options, createConsumerGroupIfNotExists: false))
            do {
                try await consumer.initialize()
                try checkCurrent(test)
            } catch {
                await consumer.shutdown()
                throw error
            }
            consumers[saveAs] = consumer
            return .null
        case "resolve_operation":
            let operationID: UInt64 = try args.required("operation_id")
            let deadline: UInt64 = try args.optional("deadline_ms") ?? 30_000
            try args.finish()
            try await client.resolveOperation(UInt128Value(operationID), timeout: .milliseconds(deadline))
            return .null
        case "abandon_operation":
            let operationID: UInt64 = try args.required("operation_id")
            try args.finish()
            try client.abandonOperation(UInt128Value(operationID))
            return .null
        case "send_binary_request":
            let code: UInt32 = try args.required("code")
            let payload: HexBytes? = try args.optional("payload_hex")
            try args.finish()
            let reply = try await client.sendRawRequest(code: code, payload: payload?.bytes ?? [])
            return .object(["payload_hex": .string(hex(reply))])
        case "send_binary_request_to_replica":
            let code: UInt32 = try args.required("code")
            let payload: HexBytes? = try args.optional("payload_hex")
            let replica: UInt8 = try args.required("replica")
            try args.finish()
            let reply = try await client.sendRawRequest(code: code, payload: payload?.bytes ?? [], replica: replica)
            return .object(["payload_hex": .string(hex(reply))])
        case "describe_options":
            let scope: OptionsScope = try args.required("scope")
            try args.finish()
            return .array(try await client.describeOptions(scope: scope).map { $0.canonical() })
        case "get_me":
            try args.finish()
            return try await client.getMe().canonical()
        case "get_client":
            let clientID: UInt32 = try args.required("client_id")
            try args.finish()
            return try await client.getClient(id: clientID)?.canonical() ?? .null
        case "get_clients":
            try args.finish()
            return .array(try await client.getClients().map { $0.canonical() })
        case "get_stats":
            try args.finish()
            return try await client.getStats().canonical()
        case "snapshot":
            let compression: SnapshotCompression = try args.required("compression")
            let types: [SystemSnapshotType] = try args.required("snapshot_types")
            try args.finish()
            let snapshot = try await client.snapshot(compression: compression, types: types)
            return .object(["payload_hex": .string(hex(snapshot.data))])
        case "create_user":
            let username: String = try args.required("username")
            let password: String = try args.required("password")
            let status: UserStatus = try args.optional("status") ?? .active
            let permissions: Permissions? = try args.optional("permissions")
            try args.finish()
            return try await client.createUser(username: username, password: password, status: status, permissions: permissions).canonical()
        case "get_user":
            let userID: Identifier = try args.required("user_id")
            try args.finish()
            return try await client.getUser(userID)?.canonical() ?? .null
        case "update_user":
            let userID: Identifier = try args.required("user_id")
            var options = UserUpdateOptions()
            options.username = try args.optional("username")
            options.status = try args.optional("status")
            try args.finish()
            try await client.updateUser(userID, options: options)
            return .null
        case "delete_user":
            let userID: Identifier = try args.required("user_id")
            try args.finish()
            try await client.deleteUser(userID)
            return .null
        case "get_users":
            try args.finish()
            return .array(try await client.getUsers().map { try $0.canonical() })
        case "get_users_page":
            let query = try args.namedPageQuery()
            try args.finish()
            return try await client.getUsersPage(query).canonical { try $0.canonical() }
        case "update_permissions":
            let userID: Identifier = try args.required("user_id")
            let permissions: Permissions? = try args.optional("permissions")
            try args.finish()
            try await client.updatePermissions(userID, permissions: permissions)
            return .null
        case "change_password":
            let userID: Identifier = try args.required("user_id")
            let currentPassword: String = try args.required("current_password")
            let newPassword: String = try args.required("new_password")
            try args.finish()
            try await client.changePassword(userID, currentPassword: currentPassword, newPassword: newPassword)
            return .null
        case "get_personal_access_tokens":
            try args.finish()
            return .array(try await client.getPersonalAccessTokens().map { $0.canonical() })
        case "create_personal_access_token":
            let name: String = try args.required("name")
            let expiry: IggyExpiry = try args.required("expiry")
            try args.finish()
            let token = try await client.createPersonalAccessToken(name: name, expiry: expiry)
            return .object(["token": .string(token.token)])
        case "delete_personal_access_token":
            let name: String = try args.required("name")
            try args.finish()
            try await client.deletePersonalAccessToken(name: name)
            return .null
        case "login_with_personal_access_token":
            let token: String = try args.required("token")
            try args.finish()
            let identity = try await client.login(personalAccessToken: token)
            return .object(["user_id": JSON(identity.userID)])
        case "get_metadata_changes":
            var query = MetadataChangesQuery(start: try args.required("start"), groups: try args.optional("groups") ?? [])
            query.limit = try args.optional("limit") ?? query.limit
            try args.finish()
            return try await client.getMetadataChanges(query).canonical()
        case "get_connection_info":
            try args.finish()
            return .object(["server_address": .string(await client.serverAddress)])
        case "get_cluster_identity":
            try args.finish()
            let identity = try await client.getClusterIdentity()
            return .object([
                "name": .string(identity.name), "geo_origin": identity.geoOrigin.map(JSON.string) ?? .null,
                "cluster_uid": identity.clusterUID.map { .string($0.description) } ?? .null,
            ])
        case "retire_geo_origin":
            let origin: String = try args.required("origin")
            try args.finish()
            try await client.retireGeoOrigin(origin: origin)
            return .null
        case "get_cluster_members_page":
            let page = try args.pageQuery()
            try args.finish()
            return try await client.getClusterMembersPage(query: page).canonical()
        case "get_cluster_operation":
            let page = try args.pageQuery()
            let selector: ClusterOperationSelector = try args.required("selector")
            try args.finish()
            return try await client.getClusterOperation(selector: selector, query: page).canonical()
        case "admit_cluster_node":
            let requestID = try args.clusterRequestID()
            let expectedRevision: UInt64 = try args.required("expected_revision")
            let requestedSlot: UInt8? = try args.optional("requested_slot")
            let endpoint: ClusterNodeEndpoint = try args.required("endpoint")
            let rack: String? = try args.optional("rack")
            let grantVerifier: HexBytes = try args.required("grant_verifier")
            let expiresAt: UInt64 = try args.required("expires_at_us")
            try args.finish()
            return try await client.admitClusterNode(
                requestID: requestID, expectedRevision: expectedRevision,
                requestedSlot: requestedSlot, endpoint: endpoint, rack: rack, grantVerifier: grantVerifier.bytes, expiresAt: expiresAt
            ).canonical()
        case "cancel_cluster_operation":
            let requestID = try args.clusterRequestID()
            let expectedRevision: UInt64 = try args.required("expected_revision")
            let operationID: UInt64 = try args.required("operation_id")
            try args.finish()
            return try await client.cancelClusterOperation(
                requestID: requestID, expectedRevision: expectedRevision,
                operationID: operationID
            ).canonical()
        case "move_cluster_partition":
            let requestID = try args.clusterRequestID()
            let expectedRevision: UInt64 = try args.required("expected_revision")
            let streamID: UInt32 = try args.required("stream_id")
            let topicID: UInt32 = try args.required("topic_id")
            let partitionID: UInt32 = try args.required("partition_id")
            let targetNodes: [UInt8] = try args.required("target_nodes")
            let primaryNode: UInt8 = try args.required("primary_node")
            try args.finish()
            return try await client.moveClusterPartition(
                requestID: requestID, expectedRevision: expectedRevision,
                streamID: streamID, topicID: topicID, partitionID: partitionID, targetNodes: targetNodes, primaryNode: primaryNode
            ).canonical()
        case "evacuate_cluster_node":
            let requestID = try args.clusterRequestID()
            let expectedRevision: UInt64 = try args.required("expected_revision")
            let nodeID: UInt8 = try args.required("node_id")
            try args.finish()
            return try await client.evacuateClusterNode(
                requestID: requestID, expectedRevision: expectedRevision,
                nodeID: nodeID
            ).canonical()
        case "redistribute_cluster_nodes":
            let requestID = try args.clusterRequestID()
            let expectedRevision: UInt64 = try args.required("expected_revision")
            let nodeIDs: [UInt8] = try args.required("node_ids")
            try args.finish()
            return try await client.redistributeClusterNodes(
                requestID: requestID, expectedRevision: expectedRevision,
                nodeIDs: nodeIDs
            ).canonical()
        case "replace_cluster_node":
            let requestID = try args.clusterRequestID()
            let expectedRevision: UInt64 = try args.required("expected_revision")
            let nodeID: UInt8 = try args.required("node_id")
            let spareNodeID: UInt8 = try args.required("spare_node_id")
            try args.finish()
            return try await client.replaceClusterNode(
                requestID: requestID, expectedRevision: expectedRevision,
                nodeID: nodeID, spareNodeID: spareNodeID
            ).canonical()
        case "maintain_cluster_node":
            let requestID = try args.clusterRequestID()
            let expectedRevision: UInt64 = try args.required("expected_revision")
            let nodeID: UInt8 = try args.required("node_id")
            try args.finish()
            return try await client.maintainClusterNode(
                requestID: requestID, expectedRevision: expectedRevision,
                nodeID: nodeID
            ).canonical()
        case "promote_metadata_voters":
            let requestID = try args.clusterRequestID()
            let expectedRevision: UInt64 = try args.required("expected_revision")
            let nodes: [UInt8] = try args.required("nodes")
            let primaryNode: UInt8 = try args.required("primary_node")
            try args.finish()
            return try await client.promoteMetadataVoters(
                requestID: requestID, expectedRevision: expectedRevision,
                nodes: nodes, primaryNode: primaryNode
            ).canonical()
        case "remove_metadata_voter":
            let requestID = try args.clusterRequestID()
            let expectedRevision: UInt64 = try args.required("expected_revision")
            let node: UInt8 = try args.required("node")
            let primaryNode: UInt8 = try args.required("primary_node")
            try args.finish()
            return try await client.removeMetadataVoter(
                requestID: requestID, expectedRevision: expectedRevision,
                node: node, primaryNode: primaryNode
            ).canonical()
        case "activate_release":
            let requestID = try args.clusterRequestID()
            let expectedRevision: UInt64 = try args.required("expected_revision")
            let sourceLevel: UInt32 = try args.required("source_level")
            let targetLevel: UInt32 = try args.required("target_level")
            try args.finish()
            return try await client.activateRelease(
                requestID: requestID, expectedRevision: expectedRevision,
                sourceLevel: sourceLevel, targetLevel: targetLevel
            ).canonical()
        case "get_cluster_metadata":
            try args.finish()
            return try await client.getClusterMetadata().canonical()
        default:
            throw Unsupported("the method \(method)")
        }
    }

    /// The next batch of a reader, or the next message of a consumer.
    private func next(_ entity: String) async throws -> JSON {
        if let reader = readers[entity] {
            guard let batch = try await reader.next() else {
                throw Fault("the reader \(entity) is closed")
            }
            return try batch.canonical()
        }
        if let consumer = consumers[entity] {
            guard let received = try await consumer.next() else {
                throw Fault("the consumer \(entity) is shut down")
            }
            return .object(["partition_id": JSON(received.partitionID), "message": try received.message.canonical()])
        }
        throw Fault("no reader or consumer \(entity)")
    }

    /// The checkpoint of a message of the last poll of a client. A test that
    /// names no such message is at fault, not the SDK.
    private func polledCheckpoint(_ position: CheckpointArgument, of entity: String) throws -> Checkpoint {
        guard let polled = polls[entity] else {
            throw Fault("\(entity) has no poll_messages answer to take a checkpoint from")
        }
        guard let checkpoint = polled.checkpoint(at: Int(position.message)) else {
            throw Fault("the last poll of \(entity) has no message \(position.message)")
        }
        return checkpoint
    }
}

/// A wait in milliseconds. Without one a read answers at once, as the
/// default poll options of the Rust SDK do.
private func milliseconds(_ value: UInt64?) -> Duration {
    .milliseconds(value ?? 0)
}
