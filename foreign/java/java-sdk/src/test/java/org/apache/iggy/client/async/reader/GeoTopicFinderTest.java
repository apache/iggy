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
import org.apache.iggy.client.async.reader.GeoTopicFinder.GeoTopicLog;
import org.apache.iggy.client.async.reader.GeoTopicFinder.GeoTopics;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyResourceNotFoundException;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.stream.StreamBase;
import org.apache.iggy.stream.StreamDetails;
import org.apache.iggy.stream.StreamOptionKey;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageCursor;
import org.apache.iggy.topic.TopicDetails;
import org.apache.iggy.topic.TopicOptionKey;
import org.apache.iggy.topic.TopicType;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.math.BigInteger;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.apache.iggy.client.async.reader.FakeGeoCatalog.serverError;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** The search of a geo topic's topics finds the shadows by the rules of the geo consumer. */
class GeoTopicFinderTest {
    private static final StreamId ORDERS = StreamId.of("orders");
    private static final TopicId PAYMENTS = TopicId.of("payments");

    private final Cluster cluster = new Cluster();

    @Test
    void findsTheLocalTopicAndEachShadowOfItsStream() {
        cluster.stream("orders", null, TopicType.GEO);
        cluster.stream("__shadow_dc-b_orders", "dc-b", TopicType.GEO);
        cluster.stream("__shadow_dc-c_orders", "dc-c", TopicType.GEO);
        cluster.stream("__shadow_dc-b_sales", "dc-b", TopicType.GEO);
        cluster.stream("__shadow_dc-b_orders_copy", null, TopicType.GEO);

        GeoTopics found = find(GeoSources.BOTH);

        assertThat(found.logs())
                .extracting(GeoTopicLog::origin, GeoTopicLog::stream)
                .containsExactly(
                        tuple(GeoOrigin.local(), "orders"),
                        tuple(GeoOrigin.shadow("dc-b"), "__shadow_dc-b_orders"),
                        tuple(GeoOrigin.shadow("dc-c"), "__shadow_dc-c_orders"));
        assertThat(found.logs())
                .allSatisfy(log -> assertThat(log.topic().name()).isEqualTo("payments"));
        assertThat(found.unreadable()).isEmpty();
        assertThat(cluster.queries)
                .allSatisfy(query -> assertThat(query.name()).contains(GeoTopicFinder.SHADOW_STREAM_PREFIX));
    }

    @Test
    void skipsAShadowStreamWithoutTheTopic() {
        cluster.stream("orders", null, TopicType.GEO);
        cluster.streamWithoutTopic("__shadow_dc-b_orders", "dc-b");

        GeoTopics found = find(GeoSources.BOTH);

        assertThat(found.logs()).extracting(GeoTopicLog::origin).containsExactly(GeoOrigin.local());
        assertThat(found.unreadable()).isEmpty();
    }

    @Test
    void reportsAShadowWhoseTopicCannotBeLookedUp() {
        cluster.stream("orders", null, TopicType.GEO);
        cluster.stream("__shadow_dc-b_orders", "dc-b", TopicType.GEO);
        cluster.stream("__shadow_dc-c_orders", "dc-c", TopicType.GEO);
        cluster.topicErrors.put("__shadow_dc-b_orders", serverError(IggyErrorCode.UNAUTHORIZED));

        GeoTopics found = find(GeoSources.BOTH);

        assertThat(found.logs())
                .extracting(GeoTopicLog::origin)
                .containsExactly(GeoOrigin.local(), GeoOrigin.shadow("dc-c"));
        assertThat(found.unreadable()).containsOnlyKeys("__shadow_dc-b_orders");
    }

    @Test
    void walksEveryPageOfTheStreams() {
        cluster.stream("orders", null, TopicType.GEO);
        cluster.stream("__shadow_dc-b_orders", "dc-b", TopicType.GEO);
        cluster.stream("__shadow_dc-c_orders", "dc-c", TopicType.GEO);
        cluster.pageSize = 1;

        GeoTopics found = find(GeoSources.SHADOWS_ONLY);

        assertThat(found.logs()).extracting(GeoTopicLog::stream).hasSize(2);
        assertThat(cluster.queries).hasSize(2);
    }

    @Test
    void localOnlyListsNoStreams() {
        cluster.stream("orders", null, TopicType.GEO);
        cluster.stream("__shadow_dc-b_orders", "dc-b", TopicType.GEO);

        GeoTopics found = find(GeoSources.LOCAL_ONLY);

        assertThat(found.logs()).extracting(GeoTopicLog::origin).containsExactly(GeoOrigin.local());
        assertThat(cluster.queries).isEmpty();
    }

    @Test
    void shadowsOnlyReadsNoLocalTopicAndChecksNothingOfIt() {
        cluster.stream("orders", null, TopicType.NORMAL);
        cluster.stream("__shadow_dc-b_orders", "dc-b", TopicType.GEO);

        GeoTopics found = find(GeoSources.SHADOWS_ONLY);

        assertThat(found.logs()).extracting(GeoTopicLog::origin).containsExactly(GeoOrigin.shadow("dc-b"));
    }

    @Test
    void refusesATopicThatIsNotAGeoTopic() {
        cluster.stream("orders", null, TopicType.NORMAL);

        assertFailsWith(GeoSources.BOTH, IggyValidationException.class, IggyErrorCode.INVALID_CONFIGURATION);
    }

    @Test
    void refusesAShadowStream() {
        cluster.stream("orders", "dc-b", TopicType.GEO);

        assertFailsWith(GeoSources.LOCAL_ONLY, IggyValidationException.class, IggyErrorCode.INVALID_CONFIGURATION);
    }

    @Test
    void failsForAMissingLocalStream() {
        assertFailsWith(GeoSources.BOTH, IggyResourceNotFoundException.class, IggyErrorCode.STREAM_NAME_NOT_FOUND);
    }

    private GeoTopics find(GeoSources sources) {
        return new GeoTopicFinder(cluster.streams(), cluster.topics())
                .find(ORDERS, PAYMENTS, sources)
                .join();
    }

    private void assertFailsWith(GeoSources sources, Class<? extends Throwable> type, IggyErrorCode code) {
        assertThatThrownBy(() -> find(sources))
                .isInstanceOf(CompletionException.class)
                .cause()
                .isInstanceOf(type)
                .extracting("errorCode")
                .isEqualTo(code);
    }

    /** Streams and topics in memory, each stream with the topic {@code payments} unless it is made without it. */
    private static final class Cluster {
        final Map<String, StreamBase> streams = new LinkedHashMap<>();
        final Map<String, TopicType> topicTypes = new HashMap<>();
        final Map<String, RuntimeException> topicErrors = new HashMap<>();
        final List<NamedPageQuery> queries = new CopyOnWriteArrayList<>();
        int pageSize = 100;

        void stream(String name, String shadowOrigin, TopicType topicType) {
            streamWithoutTopic(name, shadowOrigin);
            topicTypes.put(name, topicType);
        }

        void streamWithoutTopic(String name, String shadowOrigin) {
            Map<String, HeaderValue> derived = shadowOrigin == null
                    ? Map.of()
                    : Map.of(StreamOptionKey.SHADOW_ORIGIN.value(), HeaderValue.fromString(shadowOrigin));
            streams.put(name, new StreamBase(1L, BigInteger.ZERO, name, "0", BigInteger.ZERO, 1L, Map.of(), derived));
        }

        StreamsClient streams() {
            return proxy(StreamsClient.class, (method, arguments) -> switch (method) {
                case "getStream" -> {
                    StreamBase stream = streams.get(arguments[0].toString());
                    yield Optional.ofNullable(stream).map(found -> new StreamDetails(found, List.of()));
                }
                case "getStreamsPage" -> page((NamedPageQuery) arguments[0]);
                default -> throw new AssertionError("Unexpected streams call: " + method);
            });
        }

        TopicsClient topics() {
            return proxy(TopicsClient.class, (method, arguments) -> {
                if (!method.equals("getTopic")) {
                    throw new AssertionError("Unexpected topics call: " + method);
                }
                String stream = arguments[0].toString();
                RuntimeException error = topicErrors.get(stream);
                if (error != null) {
                    throw error;
                }
                TopicType type = topicTypes.get(stream);
                if (type == null || !arguments[1].toString().equals("payments")) {
                    return Optional.empty();
                }
                return Optional.of(new TopicDetails(
                        1L,
                        BigInteger.ZERO,
                        "payments",
                        "0",
                        BigInteger.ZERO,
                        1L,
                        List.of(),
                        Map.of(),
                        Map.of(TopicOptionKey.TOPIC_TYPE.value(), HeaderValue.fromString(type.value()))));
            });
        }

        private Page<StreamBase> page(NamedPageQuery query) {
            queries.add(query);
            String prefix = query.name().orElse("");
            List<StreamBase> matching = streams.values().stream()
                    .filter(stream -> stream.name().startsWith(prefix))
                    .toList();
            int start = query.page()
                    .cursor()
                    .map(cursor -> (int) cursor.toBytes()[0])
                    .orElse(0);
            int end = Math.min(matching.size(), start + pageSize);
            Optional<PageCursor> next =
                    end < matching.size() ? PageCursor.fromBytes(new byte[] {(byte) end}) : Optional.empty();
            return new Page<>(matching.subList(start, end), next);
        }

        @SuppressWarnings("unchecked")
        private static <C> C proxy(Class<C> type, Handler handler) {
            return (C) Proxy.newProxyInstance(
                    type.getClassLoader(), new Class<?>[] {type}, (proxy, method, arguments) -> {
                        try {
                            return CompletableFuture.completedFuture(handler.handle(method.getName(), arguments));
                        } catch (RuntimeException error) {
                            return CompletableFuture.failedFuture(error);
                        }
                    });
        }
    }

    @FunctionalInterface
    private interface Handler {
        Object handle(String method, Object[] arguments);
    }
}
