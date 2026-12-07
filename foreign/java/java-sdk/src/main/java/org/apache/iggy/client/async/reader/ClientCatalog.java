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

package org.apache.iggy.client.async.reader;

import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.stream.StreamDetails;
import org.apache.iggy.topic.TopicDetails;
import org.apache.iggy.topic.TopicType;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Finds and opens the topics of a geo consumer through the client of its reader, with the options of the reader
 * builder for each topic. It takes a copy of the builder, so a change of the builder after the build reaches no topic.
 */
final class ClientCatalog implements LogCatalog {
    private final PartitionReaderBuilder reader;
    private final TopicDirectory directory;

    ClientCatalog(PartitionReaderBuilder reader, TopicDirectory directory) {
        this.reader = reader;
        this.directory = directory;
    }

    @Override
    public CompletableFuture<LocalTopic> findLocal() {
        StreamId streamId = directory.stream();
        TopicId topicId = directory.topic();
        return directory.getStream(streamId).thenCompose(stream -> {
            StreamDetails found = stream.orElseThrow(() -> GeoTopicFinder.streamMissing(streamId));
            return directory.getTopic(streamId, topicId).thenApply(topic -> {
                TopicDetails details = topic.orElseThrow(() -> GeoTopicFinder.topicMissing(streamId, topicId));
                return new LocalTopic(
                        new TopicNames(found.name(), details.name()),
                        found.shadowOrigin(),
                        details.topicType().orElse(TopicType.NORMAL) == TopicType.GEO);
            });
        });
    }

    @Override
    public CompletableFuture<LogConsumer> openLocal() {
        return IggyConsumer.build(reader).thenApply(LogConsumer::of);
    }

    @Override
    public CompletableFuture<TopicNames> names() {
        StreamId streamId = directory.stream();
        TopicId topicId = directory.topic();
        CompletableFuture<String> streamName = streamId.getName() != null
                ? CompletableFuture.completedFuture(streamId.getName())
                : directory
                        .getStream(streamId)
                        .thenApply(stream -> stream.map(StreamDetails::name)
                                .orElseThrow(() -> GeoTopicFinder.streamMissing(streamId)));
        CompletableFuture<String> topicName = topicId.getName() != null
                ? CompletableFuture.completedFuture(topicId.getName())
                : directory
                        .getTopic(streamId, topicId)
                        .thenApply(topic -> topic.map(TopicDetails::name)
                                .orElseThrow(() -> GeoTopicFinder.topicMissing(streamId, topicId)));
        return streamName.thenCombine(topicName, TopicNames::new);
    }

    @Override
    public CompletableFuture<List<ShadowStream>> shadowStreams() {
        return GeoTopicFinder.listShadowStreams(directory::getStreamsPage);
    }

    @Override
    public CompletableFuture<Boolean> holdsTopic(String stream, String topic) {
        return directory.getTopic(StreamId.of(stream), TopicId.of(topic)).thenApply(Optional::isPresent);
    }

    @Override
    public CompletableFuture<LogConsumer> openShadow(String stream, String topic) {
        StreamId streamId = StreamId.of(stream);
        TopicId topicId = TopicId.of(topic);
        ReaderTransport transport = directory.transport(streamId, topicId);
        return createGroup(transport, streamId, topicId)
                .thenCompose(ignored -> IggyConsumer.build(reader.copyFor(transport)))
                .thenApply(LogConsumer::of);
    }

    /**
     * Creates the group on a shadow topic that has none, as the Rust geo consumer does, since an application cannot
     * create it before the shadow appears. A create that another member won counts as done. A create with an unknown
     * outcome is abandoned, so the later metadata writes of the client go on, and the next try of the shadow looks the
     * group up again.
     */
    private CompletableFuture<Void> createGroup(ReaderTransport transport, StreamId streamId, TopicId topicId) {
        ConsumerId group = directory.consumer().id();
        return directory
                .getConsumerGroup(streamId, topicId, group)
                .thenCompose(found -> found.isPresent()
                        ? CompletableFuture.completedFuture(null)
                        : directory
                                .createConsumerGroup(streamId, topicId, group.getName())
                                .<Void>thenApply(created -> null)
                                .exceptionallyCompose(error -> groupExists(error)
                                        ? CompletableFuture.completedFuture(null)
                                        : ReaderSupport.releaseUnknown(transport, error)));
    }

    private static boolean groupExists(Throwable error) {
        return ReaderSupport.unwrap(error) instanceof IggyServerException server
                && server.getErrorCode() == IggyErrorCode.CONSUMER_GROUP_NAME_ALREADY_EXISTS;
    }
}
