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

import org.apache.iggy.client.async.PartitionsClient;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.serde.BytesDeserializer;
import org.apache.iggy.serde.BytesSerializer;
import org.apache.iggy.serde.CommandCode;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * Async TCP implementation of partitions client.
 */
public class PartitionsTcpClient implements PartitionsClient {
    private static final Logger log = LoggerFactory.getLogger(PartitionsTcpClient.class);
    private static final long MAX_UNSIGNED_INT = 0xFFFF_FFFFL;

    private final Supplier<AsyncTcpConnection> connectionSupplier;
    private final Runnable topologyChanged;

    public PartitionsTcpClient(Supplier<AsyncTcpConnection> connectionSupplier) {
        this(connectionSupplier, () -> {});
    }

    /**
     * @param topologyChanged runs after this client creates or deletes
     *     partitions, when the partition contexts cached for them no longer hold
     */
    PartitionsTcpClient(Supplier<AsyncTcpConnection> connectionSupplier, Runnable topologyChanged) {
        this.connectionSupplier = connectionSupplier;
        this.topologyChanged = topologyChanged;
    }

    private AsyncTcpConnection connection() {
        return connectionSupplier.get();
    }

    @Override
    public CompletableFuture<Void> createPartitions(StreamId streamId, TopicId topicId, Long partitionsCount) {
        var payload = BytesSerializer.toBytes(streamId);
        payload.writeBytes(BytesSerializer.toBytes(topicId));
        payload.writeIntLE(partitionsCount.intValue());

        log.debug("Creating {} partitions for stream: {}, topic: {}", partitionsCount, streamId, topicId);

        return AsyncTcpConnection.mapResponse(connection().send(CommandCode.Partition.CREATE, payload), response -> {
            response.release();
            topologyChanged.run();
            return null;
        });
    }

    @Override
    public CompletableFuture<Void> deletePartitions(StreamId streamId, TopicId topicId, Long partitionsCount) {
        var payload = BytesSerializer.toBytes(streamId);
        payload.writeBytes(BytesSerializer.toBytes(topicId));
        payload.writeIntLE(partitionsCount.intValue());

        log.debug("Deleting {} partitions for stream: {}, topic: {}", partitionsCount, streamId, topicId);

        return AsyncTcpConnection.mapResponse(connection().send(CommandCode.Partition.DELETE, payload), response -> {
            response.release();
            topologyChanged.run();
            return null;
        });
    }

    @Override
    public CompletableFuture<Void> deleteSegments(
            StreamId streamId, TopicId topicId, Long partitionId, Long segmentsCount) {
        requireUnsignedInt(partitionId, "Partition id");
        requireUnsignedInt(segmentsCount, "Segments count");
        var payload = BytesSerializer.toBytes(streamId);
        var topic = BytesSerializer.toBytes(topicId);
        try {
            payload.writeBytes(topic);
        } finally {
            topic.release();
        }
        payload.writeIntLE(partitionId.intValue());
        payload.writeIntLE(segmentsCount.intValue());

        log.debug(
                "Deleting {} segments of partition: {}, stream: {}, topic: {}",
                segmentsCount,
                partitionId,
                streamId,
                topicId);

        return connection().sendAndRelease(CommandCode.Segment.DELETE, payload);
    }

    @Override
    public CompletableFuture<Page<Partition>> getPartitionsPage(StreamId streamId, TopicId topicId, PageQuery query) {
        return PageReads.read(
                connection(),
                CommandCode.Partition.GET_ALL,
                new NamedPageQuery(query),
                BytesDeserializer::readPartition,
                streamId,
                topicId);
    }

    // A wider value would wrap around on the wire: -1 becomes the largest count and deletes every sealed segment.
    private static void requireUnsignedInt(Long value, String what) {
        if (value == null || value < 0 || value > MAX_UNSIGNED_INT) {
            throw new IggyInvalidArgumentException(what + " " + value + " is not between 0 and " + MAX_UNSIGNED_INT);
        }
    }
}
