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

import org.apache.iggy.client.async.reader.LogCatalog.LocalTopic;
import org.apache.iggy.client.async.reader.LogCatalog.ShadowStream;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumergroup.ConsumerGroupDetails;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyResourceNotFoundException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.identifier.ConsumerId;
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

import java.math.BigInteger;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The build of a geo consumer refuses what cannot run, and its catalog finds the topics through the client. */
class IggyGeoConsumerBuilderTest {
    private static final StreamId ORDERS = StreamId.of("orders");
    private static final TopicId PAYMENTS = TopicId.of("payments");

    @Test
    void givenAStandaloneConsumerWhenReadingItsShadowsShouldRefuseItBeforeSendingAnything() {
        FakeTransport transport = new FakeTransport(false);

        assertRefused(
                () -> PartitionReader.builder(transport)
                        .partitions(List.of(1L))
                        .withShadows()
                        .build(),
                IggyErrorCode.INVALID_CONFIGURATION);
        assertThat(transport.membership).isEmpty();
    }

    @Test
    void givenATransportWithoutADirectoryWhenBuildingShouldRefuseTheTransport() {
        for (GeoSources sources : GeoSources.values()) {
            assertRefused(
                    () -> PartitionReader.builder(new FakeTransport(true))
                            .withShadows()
                            .sources(sources)
                            .build(),
                    IggyErrorCode.FEATURE_UNAVAILABLE);
        }
    }

    @Test
    void givenAGroupNamedByItsIdWhenBuildingShouldRefuseIt() {
        Directory directory = new Directory(Consumer.group(5L));

        assertRefused(() -> directory.reader().withShadows().build(), IggyErrorCode.INVALID_CONFIGURATION);
        assertThat(directory.lookups).isEmpty();
    }

    @Test
    void givenPartitionsForAGroupWhenBuildingAnySourcesShouldRefuseThemBeforeSendingAnything() {
        Directory directory = new Directory(Consumer.group(ConsumerId.of("billing")));

        assertThatThrownBy(() -> directory
                        .reader()
                        .partitions(List.of(1L))
                        .withShadows()
                        .sources(GeoSources.SHADOWS_ONLY)
                        .build())
                .isInstanceOf(IggyValidationException.class);
        assertThat(directory.lookups).isEmpty();
    }

    @Test
    void givenADiscoveryIntervalThatIsNotPositiveOrTooLongWhenBuildingShouldRefuseIt() {
        Directory directory = new Directory(Consumer.group(ConsumerId.of("billing")));

        assertThatThrownBy(() -> directory
                        .reader()
                        .withShadows()
                        .discoveryInterval(Duration.ZERO)
                        .build())
                .isInstanceOf(IggyInvalidArgumentException.class);
        assertRefused(
                () -> directory
                        .reader()
                        .withShadows()
                        .discoveryInterval(Duration.ofSeconds(Long.MAX_VALUE / 2))
                        .build(),
                IggyErrorCode.INVALID_CONFIGURATION);
        assertThat(directory.lookups).isEmpty();
    }

    @Test
    void givenAGeoTopicWhenFindingItShouldReportItsNamesTypeAndOrigin() throws Exception {
        Directory directory = new Directory(Consumer.group(ConsumerId.of("billing")));
        directory.topicType = TopicType.GEO;

        LocalTopic found = directory.catalog().findLocal().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(found.names()).isEqualTo(new LogCatalog.TopicNames("orders", "payments"));
        assertThat(found.geo()).isTrue();
        assertThat(found.shadowOrigin()).isEmpty();
    }

    @Test
    void givenAMissingStreamWhenFindingTheTopicShouldFailWithStreamNotFound() {
        Directory directory = new Directory(Consumer.group(ConsumerId.of("billing")));
        directory.streamExists = false;

        assertThatThrownBy(() -> directory.catalog().findLocal().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .cause()
                .isInstanceOfSatisfying(
                        IggyResourceNotFoundException.class,
                        missing -> assertThat(missing.getErrorCode()).isEqualTo(IggyErrorCode.STREAM_NAME_NOT_FOUND));
    }

    @Test
    void givenANormalTopicWhenBuildingThroughTheClientShouldRefuseItBeforeJoiningItsGroup() {
        Directory directory = new Directory(Consumer.group(ConsumerId.of("billing")));
        directory.topicType = TopicType.NORMAL;

        CompletableFuture<IggyGeoConsumer> built =
                directory.reader().withShadows().build();

        assertThatThrownBy(() -> built.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .cause()
                .isInstanceOfSatisfying(
                        IggyValidationException.class,
                        refused -> assertThat(refused.getErrorCode()).isEqualTo(IggyErrorCode.INVALID_CONFIGURATION));
        assertThat(directory.transports).isEmpty();
        assertThat(directory.local.membership).isEmpty();
    }

    @Test
    void givenPagesOfStreamsWhenListingTheShadowsShouldWalkEveryPageAndKeepOnlyMarkedStreams() throws Exception {
        Directory directory = new Directory(Consumer.group(ConsumerId.of("billing")));
        directory.pages.add(new Page<>(
                List.of(streamBase("__shadow_dc-b_orders", "dc-b"), streamBase("__shadow_lookalike", null)),
                Optional.of(PageCursor.parse(PageCursor.PREFIX + "AQ"))));
        directory.pages.add(new Page<>(List.of(streamBase("__shadow_dc-c_orders", "dc-c")), Optional.empty()));

        List<ShadowStream> shadows = directory.catalog().shadowStreams().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(shadows)
                .containsExactly(
                        new ShadowStream("__shadow_dc-b_orders", "dc-b"),
                        new ShadowStream("__shadow_dc-c_orders", "dc-c"));
        assertThat(directory.queries).hasSize(2);
        assertThat(directory.queries.get(0).name()).contains(IggyGeoConsumer.SHADOW_STREAM_PREFIX);
        assertThat(directory.queries.get(1).page().cursor()).isPresent();
    }

    @Test
    void givenAGeoTopicAndAShadowWhenBuildingThroughTheClientShouldJoinAGroupOnEachTopic() throws Exception {
        Directory directory = new Directory(Consumer.group(ConsumerId.of("billing")));
        directory.topicType = TopicType.GEO;
        directory.pages.add(new Page<>(
                List.of(streamBase("__shadow_dc-b_orders", "dc-b"), streamBase("__shadow_dc-b_ordersx", "dc-b")),
                Optional.empty()));
        directory.topics.add("__shadow_dc-b_orders");
        directory.topics.add("__shadow_dc-b_ordersx");

        IggyGeoConsumer consumer =
                directory.reader().withShadows().build().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        PartitionReaderStoredOffsetTest.await(() -> consumer.origins().size() == 2);

        assertThat(consumer.name()).isEqualTo("billing");
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local(), GeoOrigin.shadow("dc-b"));
        assertThat(directory.transports).containsOnlyKeys("__shadow_dc-b_orders");
        assertThat(directory.local.membership).contains("join");
        assertThat(directory.transports.get("__shadow_dc-b_orders").membership).contains("join");
        consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Test
    void givenAShadowTopicWithoutTheGroupWhenJoiningShouldCreateTheGroupFirst() throws Exception {
        Directory directory = new Directory(Consumer.group(ConsumerId.of("billing")));
        directory.pages.add(new Page<>(
                List.of(streamBase("__shadow_dc-b_orders", "dc-b"), streamBase("__shadow_dc-c_orders", "dc-c")),
                Optional.empty()));
        directory.topics.add("__shadow_dc-b_orders");
        directory.topics.add("__shadow_dc-c_orders");
        // Another member created the group on dc-c after the lookup.
        directory.createFailures.put(
                "__shadow_dc-c_orders",
                IggyServerException.fromTcpResponse(
                        IggyErrorCode.CONSUMER_GROUP_NAME_ALREADY_EXISTS.getCode(), new byte[0]));

        IggyGeoConsumer consumer =
                directory.reader().withShadows().build().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        PartitionReaderStoredOffsetTest.await(() -> consumer.origins().size() == 3);

        assertThat(directory.creates).containsExactly("__shadow_dc-b_orders/payments billing");
        assertThat(directory.transports.get("__shadow_dc-b_orders").membership).contains("join");
        assertThat(directory.transports.get("__shadow_dc-c_orders").membership).contains("join");
        assertThat(directory.local.membership).contains("join");
        consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Test
    void givenABuilderChangedAfterTheBuildWhenAShadowJoinsLaterShouldOpenItWithTheOptionsOfTheBuild() throws Exception {
        Directory directory = new Directory(Consumer.group(ConsumerId.of("billing")));
        // The first listing finds no shadow, so dc-b joins after the build.
        directory.pages.add(new Page<>(List.of(), Optional.empty()));
        directory.pages.add(new Page<>(List.of(streamBase("__shadow_dc-b_orders", "dc-b")), Optional.empty()));
        directory.topics.add("__shadow_dc-b_orders");
        PartitionReaderBuilder builder = directory.reader();

        IggyGeoConsumer consumer = builder.withShadows()
                .discoveryInterval(Duration.ofMillis(20))
                .build()
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        // A group reader with chosen partitions fails its build.
        builder.partitions(List.of(1L));
        PartitionReaderStoredOffsetTest.await(() -> consumer.origins().size() == 2);

        assertThat(consumer.origins()).containsExactly(GeoOrigin.local(), GeoOrigin.shadow("dc-b"));
        assertThat(directory.transports.get("__shadow_dc-b_orders").membership).contains("join");
        consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static void assertRefused(Runnable build, IggyErrorCode code) {
        assertThatThrownBy(build::run)
                .isInstanceOfSatisfying(
                        IggyValidationException.class,
                        refused -> assertThat(refused.getErrorCode()).isEqualTo(code));
    }

    private static StreamBase streamBase(String name, String shadowOrigin) {
        Map<String, HeaderValue> derived = shadowOrigin == null
                ? Map.of()
                : Map.of(StreamOptionKey.SHADOW_ORIGIN.value(), HeaderValue.fromString(shadowOrigin));
        return new StreamBase(1L, BigInteger.ZERO, name, "0", BigInteger.ZERO, 1L, Map.of(), derived);
    }

    /** The client of a reader in memory: one stream with one topic, and the pages of a listing of the streams. */
    private static final class Directory implements TopicDirectory {
        final FakeTransport local = new FakeTransport(true);
        final Consumer consumer;
        final List<String> lookups = new CopyOnWriteArrayList<>();
        final List<Page<StreamBase>> pages = new CopyOnWriteArrayList<>();
        final List<NamedPageQuery> queries = new CopyOnWriteArrayList<>();
        // The shadow streams that hold the topic.
        final List<String> topics = new CopyOnWriteArrayList<>();
        final Map<String, FakeTransport> transports = new HashMap<>();
        // The streams whose topic has the group, the stream of this cluster among them.
        final Set<String> groups = ConcurrentHashMap.newKeySet();
        final Map<String, RuntimeException> createFailures = new ConcurrentHashMap<>();
        final List<String> creates = new CopyOnWriteArrayList<>();
        volatile boolean streamExists = true;
        volatile TopicType topicType = TopicType.GEO;

        Directory(Consumer consumer) {
            this.consumer = consumer;
            local.directory = this;
            groups.add("orders");
        }

        PartitionReaderBuilder reader() {
            return PartitionReader.builder(local);
        }

        ClientCatalog catalog() {
            return new ClientCatalog(reader(), this);
        }

        @Override
        public StreamId stream() {
            return ORDERS;
        }

        @Override
        public TopicId topic() {
            return PAYMENTS;
        }

        @Override
        public Consumer consumer() {
            return consumer;
        }

        @Override
        public CompletableFuture<Optional<StreamDetails>> getStream(StreamId streamId) {
            lookups.add("stream " + streamId);
            return CompletableFuture.completedFuture(
                    streamExists && streamId.toString().equals("orders")
                            ? Optional.of(new StreamDetails(streamBase("orders", null), List.of()))
                            : Optional.empty());
        }

        @Override
        public CompletableFuture<Optional<TopicDetails>> getTopic(StreamId streamId, TopicId topicId) {
            lookups.add("topic " + streamId + "/" + topicId);
            boolean holds = streamId.toString().equals("orders") || topics.contains(streamId.toString());
            Map<String, HeaderValue> derived =
                    Map.of(TopicOptionKey.TOPIC_TYPE.value(), HeaderValue.fromString(topicType.value()));
            return CompletableFuture.completedFuture(
                    holds && topicId.toString().equals("payments")
                            ? Optional.of(new TopicDetails(
                                    1L,
                                    BigInteger.ZERO,
                                    "payments",
                                    "0",
                                    BigInteger.ZERO,
                                    1L,
                                    List.of(),
                                    Map.of(),
                                    derived))
                            : Optional.empty());
        }

        @Override
        public CompletableFuture<Page<StreamBase>> getStreamsPage(NamedPageQuery query) {
            queries.add(query);
            int index = queries.size() - 1;
            return CompletableFuture.completedFuture(
                    index < pages.size() ? pages.get(index) : new Page<>(List.of(), Optional.empty()));
        }

        @Override
        public CompletableFuture<Optional<ConsumerGroupDetails>> getConsumerGroup(
                StreamId streamId, TopicId topicId, ConsumerId groupId) {
            lookups.add("group " + streamId + "/" + topicId + " " + groupId);
            return CompletableFuture.completedFuture(
                    groups.contains(streamId.toString())
                            ? Optional.of(new ConsumerGroupDetails(1L, groupId.toString(), 1L, 0L, List.of()))
                            : Optional.empty());
        }

        @Override
        public CompletableFuture<ConsumerGroupDetails> createConsumerGroup(
                StreamId streamId, TopicId topicId, String name) {
            RuntimeException failure = createFailures.get(streamId.toString());
            if (failure != null) {
                return CompletableFuture.failedFuture(failure);
            }
            creates.add(streamId + "/" + topicId + " " + name);
            groups.add(streamId.toString());
            return CompletableFuture.completedFuture(new ConsumerGroupDetails(1L, name, 1L, 0L, List.of()));
        }

        @Override
        public synchronized ReaderTransport transport(StreamId streamId, TopicId topicId) {
            FakeTransport transport = new FakeTransport(true);
            transports.put(streamId.toString(), transport);
            return transport;
        }
    }
}
