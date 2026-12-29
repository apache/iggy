/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.iggy.client.async.tcp;

import io.netty.buffer.Unpooled;
import org.apache.iggy.client.async.ConsumerGroupsClient;
import org.apache.iggy.consumergroup.ConsumerGroup;
import org.apache.iggy.consumergroup.ConsumerGroupAssignment;
import org.apache.iggy.consumergroup.ConsumerGroupDetails;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.serde.BytesDeserializer;
import org.apache.iggy.serde.BytesSerializer;
import org.apache.iggy.serde.CommandCode;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.Page;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Async TCP implementation of consumer groups client.
 */
public class ConsumerGroupsTcpClient implements ConsumerGroupsClient {
    private static final Logger log = LoggerFactory.getLogger(ConsumerGroupsTcpClient.class);

    private final Supplier<AsyncTcpConnection> connectionSupplier;
    // The assignment of the last sync reply of each group. A reply that names no membership removes it, and so does a
    // join.
    private final Map<ClientRoutingState.GroupKey, ConsumerGroupAssignment> synced = new ConcurrentHashMap<>();

    public ConsumerGroupsTcpClient(Supplier<AsyncTcpConnection> connectionSupplier) {
        this.connectionSupplier = connectionSupplier;
    }

    private AsyncTcpConnection connection() {
        return connectionSupplier.get();
    }

    @Override
    public CompletableFuture<Optional<ConsumerGroupDetails>> getConsumerGroup(
            StreamId streamId, TopicId topicId, ConsumerId groupId) {
        var payload = BytesSerializer.toBytes(streamId);
        payload.writeBytes(BytesSerializer.toBytes(topicId));
        payload.writeBytes(BytesSerializer.toBytes(groupId));

        log.debug("Getting consumer group - Stream: {}, Topic: {}, Group: {}", streamId, topicId, groupId);

        return TcpConnectionSupport.mapResponse(
                connection().send(CommandCode.ConsumerGroup.GET.getValue(), payload), response -> {
                    try {
                        if (response.isReadable()) {
                            return Optional.of(BytesDeserializer.readConsumerGroupDetails(response));
                        } else {
                            return Optional.empty();
                        }
                    } finally {
                        response.release();
                    }
                });
    }

    @Override
    public CompletableFuture<List<ConsumerGroup>> getConsumerGroups(StreamId streamId, TopicId topicId) {
        log.debug("Getting consumer groups - Stream: {}, Topic: {}", streamId, topicId);

        return PageReads.readWholeList(
                connectionSupplier,
                CommandCode.ConsumerGroup.GET_ALL,
                BytesDeserializer::readConsumerGroup,
                streamId,
                topicId);
    }

    @Override
    public CompletableFuture<Page<ConsumerGroup>> getConsumerGroupsPage(
            StreamId streamId, TopicId topicId, NamedPageQuery query) {
        return PageReads.read(
                connection(),
                CommandCode.ConsumerGroup.GET_ALL,
                query,
                BytesDeserializer::readConsumerGroup,
                streamId,
                topicId);
    }

    @Override
    public CompletableFuture<ConsumerGroupDetails> createConsumerGroup(
            StreamId streamId, TopicId topicId, String name) {
        var payload = BytesSerializer.toBytes(streamId);
        payload.writeBytes(BytesSerializer.toBytes(topicId));
        payload.writeBytes(BytesSerializer.toBytes(name, "name"));

        log.debug("Creating consumer group - Stream: {}, Topic: {}, Name: {}", streamId, topicId, name);

        return TcpConnectionSupport.mapResponse(
                connection().send(CommandCode.ConsumerGroup.CREATE.getValue(), payload), response -> {
                    try {
                        return BytesDeserializer.readConsumerGroupDetails(response);
                    } finally {
                        response.release();
                    }
                });
    }

    @Override
    public CompletableFuture<Void> deleteConsumerGroup(StreamId streamId, TopicId topicId, ConsumerId groupId) {
        var payload = BytesSerializer.toBytes(streamId);
        payload.writeBytes(BytesSerializer.toBytes(topicId));
        payload.writeBytes(BytesSerializer.toBytes(groupId));

        log.debug("Deleting consumer group - Stream: {}, Topic: {}, Group: {}", streamId, topicId, groupId);

        return connection().sendAndRelease(CommandCode.ConsumerGroup.DELETE, payload);
    }

    @Override
    public CompletableFuture<Void> joinConsumerGroup(StreamId streamId, TopicId topicId, ConsumerId groupId) {
        var payload = Unpooled.buffer();

        // Serialize stream ID
        payload.writeBytes(BytesSerializer.toBytes(streamId));

        // Serialize topic ID
        payload.writeBytes(BytesSerializer.toBytes(topicId));

        // Serialize consumer group ID
        payload.writeBytes(BytesSerializer.toBytes(groupId));

        log.debug("Joining consumer group - Stream: {}, Topic: {}, Group: {}", streamId, topicId, groupId);

        // A group that was deleted and created again counts its sync generation from 0, so its sync reply can equal
        // the one of the old group. A client becomes a member only by its own join, so the first sync after a join
        // counts as a changed assignment.
        synced.remove(ClientRoutingState.groupKey(streamId, topicId, groupId));
        return connection().sendAndRelease(CommandCode.ConsumerGroup.JOIN, payload);
    }

    @Override
    public CompletableFuture<Void> leaveConsumerGroup(StreamId streamId, TopicId topicId, ConsumerId groupId) {
        var payload = Unpooled.buffer();

        // Serialize stream ID
        payload.writeBytes(BytesSerializer.toBytes(streamId));

        // Serialize topic ID
        payload.writeBytes(BytesSerializer.toBytes(topicId));

        // Serialize consumer group ID
        payload.writeBytes(BytesSerializer.toBytes(groupId));

        log.debug("Leaving consumer group - Stream: {}, Topic: {}, Group: {}", streamId, topicId, groupId);

        return connection().sendAndRelease(CommandCode.ConsumerGroup.LEAVE, payload);
    }

    @Override
    public CompletableFuture<Optional<ConsumerGroupAssignment>> syncConsumerGroup(
            StreamId streamId, TopicId topicId, ConsumerId groupId) {
        return syncConsumerGroup(streamId, topicId, groupId, 0);
    }

    CompletableFuture<Optional<ConsumerGroupAssignment>> syncConsumerGroup(
            StreamId streamId, TopicId topicId, ConsumerId groupId, long deadline) {
        return syncConsumerGroup(streamId, topicId, groupId, deadline, new AsyncTcpConnection.TransientFailoverState());
    }

    CompletableFuture<Optional<ConsumerGroupAssignment>> syncConsumerGroup(
            StreamId streamId,
            TopicId topicId,
            ConsumerId groupId,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state) {
        var payload = Unpooled.buffer();
        payload.writeBytes(BytesSerializer.toBytes(streamId));
        payload.writeBytes(BytesSerializer.toBytes(topicId));
        payload.writeBytes(BytesSerializer.toBytes(groupId));

        log.debug("Syncing consumer group assignment - Stream: {}, Topic: {}, Group: {}", streamId, topicId, groupId);

        var group = ClientRoutingState.groupKey(streamId, topicId, groupId);
        // An empty body means "not a member", which exchangeForOptional maps
        // to an empty Optional; a member owning zero partitions still gets a
        // non-empty body with a zero partition count.
        return TcpConnectionSupport.mapResponse(
                connection().send(CommandCode.ConsumerGroup.SYNC.getValue(), payload, deadline, state), response -> {
                    try {
                        if (!response.isReadable()) {
                            synced.remove(group);
                            return Optional.empty();
                        }
                        var assignment = BytesDeserializer.readConsumerGroupAssignment(response);
                        // A handover installs each owner in a later metadata op than the join, and a primary that has
                        // not applied it refuses a read as not owned. So the reads of a changed assignment wait for
                        // the commit that the reply was read at.
                        if (!assignment.equals(synced.get(group))) {
                            connection().sessionOwner().observeMetadata(state.replyCommit());
                            synced.put(group, assignment);
                        }
                        return Optional.of(assignment);
                    } finally {
                        response.release();
                    }
                });
    }
}
