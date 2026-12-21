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

import org.apache.iggy.client.async.StreamsClient;
import org.apache.iggy.client.async.TopicsClient;
import org.apache.iggy.client.async.reader.LogCatalog.LocalTopic;
import org.apache.iggy.client.async.reader.LogCatalog.ShadowStream;
import org.apache.iggy.client.async.reader.LogCatalog.TopicNames;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyResourceNotFoundException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.stream.StreamBase;
import org.apache.iggy.stream.StreamDetails;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageQuery;
import org.apache.iggy.topic.TopicDetails;
import org.apache.iggy.topic.TopicType;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import static org.apache.iggy.client.async.reader.ReaderSupport.unwrap;

/**
 * Finds the topic in this cluster and the shadow topics of a geo topic, by the rules that {@link IggyGeoConsumer}
 * follows: a shadow topic has the name of the topic, in the stream that the server marks with a {@code shadow_origin}
 * and names {@code __shadow_{origin}_{stream}}.
 *
 * <p>For a reader that assigns the partitions of these topics itself, such as the split enumerator of a stream
 * processor. Such a reader runs the search again from time to time, to find a shadow that appeared or went away.
 */
public final class GeoTopicFinder {
    /** A shadow stream is named {@code __shadow_{origin}_{stream}}, the only link from it to the stream it shadows. */
    public static final String SHADOW_STREAM_PREFIX = "__shadow_";

    private static final Set<IggyErrorCode> MISSING_LOG_CODES = EnumSet.of(
            IggyErrorCode.STREAM_ID_NOT_FOUND,
            IggyErrorCode.STREAM_NAME_NOT_FOUND,
            IggyErrorCode.TOPIC_ID_NOT_FOUND,
            IggyErrorCode.TOPIC_NAME_NOT_FOUND);

    private final StreamsClient streams;
    private final TopicsClient topics;

    public GeoTopicFinder(StreamsClient streams, TopicsClient topics) {
        this.streams = Objects.requireNonNull(streams, "streams");
        this.topics = Objects.requireNonNull(topics, "topics");
    }

    /**
     * Looks up the topics of {@code sources}. When it reads the topic in this cluster, it refuses a topic that is not
     * a geo topic and a stream that is a shadow stream, as {@link IggyGeoConsumerBuilder#build()} does. The shadow
     * streams are those that the user may list.
     *
     * @return the topics found, or a future that fails with {@link IggyErrorCode#INVALID_CONFIGURATION} for those
     *         refusals, with an {@link IggyResourceNotFoundException} for a missing stream or topic in this cluster,
     *         and with the error of a lookup of the stream or the topic or of the list of the streams. A shadow topic
     *         whose lookup fails with another error than a missing stream or topic is in
     *         {@link GeoTopics#unreadable()}.
     */
    public CompletableFuture<GeoTopics> find(StreamId stream, TopicId topic, GeoSources sources) {
        Objects.requireNonNull(sources, "sources");
        CompletableFuture<Found> local = sources.readsLocal() ? findLocal(stream, topic) : findNames(stream, topic);
        if (!sources.readsShadows()) {
            return local.thenApply(found -> new GeoTopics(found.logs(), Map.of()));
        }
        return local.thenCompose(
                found -> listShadowStreams(streams::getStreamsPage).thenCompose(listed -> findShadows(found, listed)));
    }

    /** The name of the shadow stream of {@code origin} for the stream {@code streamName}. */
    public static String shadowStreamName(String origin, String streamName) {
        return SHADOW_STREAM_PREFIX + origin + "_" + streamName;
    }

    /** Whether {@code error} says that the stream or the topic of a log does not exist. */
    public static boolean namesMissingLog(Throwable error) {
        Throwable cause = error instanceof ReadException ? error.getCause() : error;
        return cause instanceof IggyServerException server && MISSING_LOG_CODES.contains(server.getErrorCode());
    }

    /** Why a geo consumer does not read the topic in this cluster, if it does not. */
    static Optional<IggyValidationException> localRefusal(LocalTopic found) {
        if (found.shadowOrigin().isPresent()) {
            return Optional.of(IggyGeoConsumer.refusal(
                    IggyErrorCode.INVALID_CONFIGURATION, "Stream " + found.names().stream() + " is a shadow stream"));
        }
        if (!found.geo()) {
            return Optional.of(IggyGeoConsumer.refusal(
                    IggyErrorCode.INVALID_CONFIGURATION,
                    "Topic " + found.names().topic() + " is not a geo topic"));
        }
        return Optional.empty();
    }

    /** Walks the pages of the streams whose name holds the prefix of a shadow stream, and keeps the shadow streams. */
    static CompletableFuture<List<ShadowStream>> listShadowStreams(
            Function<NamedPageQuery, CompletableFuture<Page<StreamBase>>> pages) {
        NamedPageQuery query = new NamedPageQuery(
                PageQuery.builder().limit(PageQuery.MAX_LIMIT).build(), Optional.of(SHADOW_STREAM_PREFIX));
        return collectShadowStreams(pages, query, new ArrayList<>());
    }

    /** The shadow streams of {@code listed} that shadow the stream {@code streamName}. */
    static List<ShadowStream> shadowsOf(String streamName, List<ShadowStream> listed) {
        return listed.stream()
                .filter(shadow -> shadow.name().equals(shadowStreamName(shadow.origin(), streamName)))
                .toList();
    }

    static IggyResourceNotFoundException streamMissing(StreamId streamId) {
        IggyErrorCode code =
                streamId.getName() != null ? IggyErrorCode.STREAM_NAME_NOT_FOUND : IggyErrorCode.STREAM_ID_NOT_FOUND;
        return new IggyResourceNotFoundException(
                code, code.getCode(), "Stream " + streamId + " was not found", Optional.empty(), Optional.empty());
    }

    static IggyResourceNotFoundException topicMissing(StreamId streamId, TopicId topicId) {
        IggyErrorCode code =
                topicId.getName() != null ? IggyErrorCode.TOPIC_NAME_NOT_FOUND : IggyErrorCode.TOPIC_ID_NOT_FOUND;
        return new IggyResourceNotFoundException(
                code,
                code.getCode(),
                "Topic " + topicId + " was not found in stream " + streamId,
                Optional.empty(),
                Optional.empty());
    }

    private CompletableFuture<Found> findLocal(StreamId streamId, TopicId topicId) {
        return streams.getStream(streamId).thenCompose(stream -> {
            StreamDetails foundStream = stream.orElseThrow(() -> streamMissing(streamId));
            return topics.getTopic(streamId, topicId).thenApply(topic -> {
                TopicDetails details = topic.orElseThrow(() -> topicMissing(streamId, topicId));
                LocalTopic found = new LocalTopic(
                        new TopicNames(foundStream.name(), details.name()),
                        foundStream.shadowOrigin(),
                        details.topicType().orElse(TopicType.NORMAL) == TopicType.GEO);
                localRefusal(found).ifPresent(refusal -> {
                    throw refusal;
                });
                return new Found(
                        found.names(), List.of(new GeoTopicLog(GeoOrigin.local(), foundStream.name(), details)));
            });
        });
    }

    private CompletableFuture<Found> findNames(StreamId streamId, TopicId topicId) {
        CompletableFuture<String> streamName = streamId.getName() != null
                ? CompletableFuture.completedFuture(streamId.getName())
                : streams.getStream(streamId)
                        .thenApply(
                                stream -> stream.map(StreamDetails::name).orElseThrow(() -> streamMissing(streamId)));
        CompletableFuture<String> topicName = topicId.getName() != null
                ? CompletableFuture.completedFuture(topicId.getName())
                : topics.getTopic(streamId, topicId)
                        .thenApply(topic ->
                                topic.map(TopicDetails::name).orElseThrow(() -> topicMissing(streamId, topicId)));
        return streamName.thenCombine(
                topicName, (stream, topic) -> new Found(new TopicNames(stream, topic), List.of()));
    }

    private CompletableFuture<GeoTopics> findShadows(Found found, List<ShadowStream> listed) {
        List<ShadowStream> shadows = shadowsOf(found.names().stream(), listed);
        List<CompletableFuture<ShadowLookup>> lookups = new ArrayList<>(shadows.size());
        for (ShadowStream shadow : shadows) {
            lookups.add(lookUpShadow(shadow, found.names().topic()));
        }
        return CompletableFuture.allOf(lookups.toArray(CompletableFuture[]::new))
                .thenApply(ignored -> {
                    List<GeoTopicLog> logs = new ArrayList<>(found.logs());
                    Map<String, Throwable> unreadable = new LinkedHashMap<>();
                    for (CompletableFuture<ShadowLookup> lookup : lookups) {
                        ShadowLookup result = lookup.join();
                        if (result.log() != null) {
                            logs.add(result.log());
                        } else if (result.error() != null) {
                            unreadable.put(result.shadow().name(), result.error());
                        }
                    }
                    return new GeoTopics(logs, unreadable);
                });
    }

    private CompletableFuture<ShadowLookup> lookUpShadow(ShadowStream shadow, String topicName) {
        CompletableFuture<Optional<TopicDetails>> lookup;
        try {
            lookup = topics.getTopic(StreamId.of(shadow.name()), TopicId.of(topicName));
        } catch (RuntimeException error) {
            lookup = CompletableFuture.failedFuture(error);
        }
        return lookup.handle((topic, error) -> {
            if (error == null) {
                return new ShadowLookup(
                        shadow,
                        topic.map(details -> new GeoTopicLog(GeoOrigin.shadow(shadow.origin()), shadow.name(), details))
                                .orElse(null),
                        null);
            }
            Throwable cause = unwrap(error);
            return new ShadowLookup(shadow, null, namesMissingLog(cause) ? null : cause);
        });
    }

    private static CompletableFuture<List<ShadowStream>> collectShadowStreams(
            Function<NamedPageQuery, CompletableFuture<Page<StreamBase>>> pages,
            NamedPageQuery query,
            List<ShadowStream> shadows) {
        return pages.apply(query).thenCompose(page -> {
            for (StreamBase stream : page.items()) {
                stream.shadowOrigin().ifPresent(origin -> shadows.add(new ShadowStream(stream.name(), origin)));
            }
            return page.next()
                    .map(next -> collectShadowStreams(pages, query.withCursor(next), shadows))
                    .orElseGet(() -> CompletableFuture.completedFuture(shadows));
        });
    }

    /**
     * One topic of a geo topic.
     *
     * @param origin where its messages were written: local for the topic in this cluster
     * @param stream the name of its stream, a shadow stream for a shadow topic
     * @param topic the topic, with its partitions
     */
    public record GeoTopicLog(GeoOrigin origin, String stream, TopicDetails topic) {}

    /**
     * What a search found.
     *
     * @param logs the topic in this cluster when the search reads it, then the shadow topics found
     * @param unreadable the shadow streams whose topic could not be looked up, with the error of the lookup
     */
    public record GeoTopics(List<GeoTopicLog> logs, Map<String, Throwable> unreadable) {
        public GeoTopics {
            logs = List.copyOf(logs);
            unreadable = Map.copyOf(unreadable);
        }
    }

    private record Found(TopicNames names, List<GeoTopicLog> logs) {}

    private record ShadowLookup(ShadowStream shadow, GeoTopicLog log, Throwable error) {}
}
