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
import org.apache.iggy.exception.IggyResourceNotFoundException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.stream.StreamBase;
import org.apache.iggy.stream.StreamDetails;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.PageQuery;
import org.apache.iggy.topic.TopicDetails;
import org.apache.iggy.topic.TopicType;

import java.util.ArrayList;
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
            StreamDetails found = stream.orElseThrow(() -> streamMissing(streamId));
            return directory.getTopic(streamId, topicId).thenApply(topic -> {
                TopicDetails details = topic.orElseThrow(() -> topicMissing(streamId, topicId));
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
                        .thenApply(
                                stream -> stream.map(StreamDetails::name).orElseThrow(() -> streamMissing(streamId)));
        CompletableFuture<String> topicName = topicId.getName() != null
                ? CompletableFuture.completedFuture(topicId.getName())
                : directory
                        .getTopic(streamId, topicId)
                        .thenApply(topic ->
                                topic.map(TopicDetails::name).orElseThrow(() -> topicMissing(streamId, topicId)));
        return streamName.thenCombine(topicName, TopicNames::new);
    }

    @Override
    public CompletableFuture<List<ShadowStream>> shadowStreams() {
        NamedPageQuery query = new NamedPageQuery(
                PageQuery.builder().limit(PageQuery.MAX_LIMIT).build(),
                Optional.of(IggyGeoConsumer.SHADOW_STREAM_PREFIX));
        return listShadowStreams(query, new ArrayList<>());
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

    /** Walks the pages of the streams whose name holds the prefix of a shadow stream, and keeps the shadow streams. */
    private CompletableFuture<List<ShadowStream>> listShadowStreams(NamedPageQuery query, List<ShadowStream> shadows) {
        return directory.getStreamsPage(query).thenCompose(page -> {
            for (StreamBase stream : page.items()) {
                stream.shadowOrigin().ifPresent(origin -> shadows.add(new ShadowStream(stream.name(), origin)));
            }
            return page.next()
                    .map(next -> listShadowStreams(query.withCursor(next), shadows))
                    .orElseGet(() -> CompletableFuture.completedFuture(shadows));
        });
    }

    private static IggyResourceNotFoundException streamMissing(StreamId streamId) {
        IggyErrorCode code =
                streamId.getName() != null ? IggyErrorCode.STREAM_NAME_NOT_FOUND : IggyErrorCode.STREAM_ID_NOT_FOUND;
        return new IggyResourceNotFoundException(
                code, code.getCode(), "Stream " + streamId + " was not found", Optional.empty(), Optional.empty());
    }

    private static IggyResourceNotFoundException topicMissing(StreamId streamId, TopicId topicId) {
        IggyErrorCode code =
                topicId.getName() != null ? IggyErrorCode.TOPIC_NAME_NOT_FOUND : IggyErrorCode.TOPIC_ID_NOT_FOUND;
        return new IggyResourceNotFoundException(
                code,
                code.getCode(),
                "Topic " + topicId + " was not found in stream " + streamId,
                Optional.empty(),
                Optional.empty());
    }
}
