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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Request;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.RequestHandler;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.client.async.tcp.vsr.VsrOperation;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.BytesSerializer;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientFetchMessagesTest.lastInt;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientFetchMessagesTest.messages;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientFetchMessagesTest.node;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientFetchMessagesTest.unexpected;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_PARTITION_ROUTE_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.threeNodeMetadata;
import static org.apache.iggy.client.async.tcp.RackCacheTest.nodeRacks;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A client in a rack against three mock nodes: node 0 in zone-b, the leader and the primary of every partition that a
 * fetch reads, node 1 in zone-a, the rack of the client, and node 2 in zone-c.
 */
class AsyncIggyTcpClientRackAwareTest {
    private static final String RACK = "zone-a";
    private static final int FETCH_CODE = CommandCode.Messages.FETCH_MESSAGES.getValue();
    private static final int FETCH_FROM_REPLICA_CODE = CommandCode.Messages.FETCH_MESSAGES_FROM_REPLICA.getValue();
    private static final int GET_NODE_RACKS_CODE = CommandCode.System.GET_NODE_RACKS.getValue();
    private static final int GET_PARTITIONS_CODE = CommandCode.Partition.GET_ALL.getValue();
    private static final int CANCEL_CODE = CommandCode.Messages.CANCEL_DEFERRED_REQUEST.getValue();
    private static final int GET_STATS_CODE = CommandCode.System.GET_STATS.getValue();
    private static final int OPERATION_SEND_MESSAGES = 160;
    // The partition id of a send to a numeric stream and topic, after the metadata length and both identifiers.
    private static final int SEND_PARTITION_OFFSET = 18;
    private static final int NOT_PRIMARY = IggyErrorCode.NOT_PRIMARY.getCode();
    private static final int UNAUTHENTICATED = IggyErrorCode.UNAUTHENTICATED.getCode();
    private static final int STALE_CLIENT = IggyErrorCode.STALE_CLIENT.getCode();
    // The consumer, stream and topic of numeric ids that lead a fetch, which its limits follow.
    private static final int FETCH_LIMITS = 19;
    private static final long COUNT = 100;
    private static final StreamId STREAM = StreamId.of(1L);
    private static final TopicId TOPIC = TopicId.of(1L);
    private static final Consumer CONSUMER = Consumer.of(ConsumerId.of(7L));
    private static final Consumer GROUP = Consumer.group(ConsumerId.of(7L));
    private static final DeferredPollOptions FETCH = DeferredPollOptions.defaults();
    // No wait and a budget just past the reply margin, so a read that gets no reply ends soon.
    private static final DeferredPollOptions SHORT_FETCH = new DeferredPollOptions(
            Duration.ZERO,
            DeferredPollOptions.DEFAULT_MIN_COUNT,
            DeferredPollOptions.DEFAULT_MAX_BYTES,
            DeferredPollOptions.REPLY_MARGIN.plusMillis(500));
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    // MAX_DEFERRED_REQUESTS of PollRouter.
    private static final int DEFERRED_SLOTS = 64;
    // Long enough for a fetch that skipped admission to reach the primary.
    private static final Duration HOLD = Duration.ofMillis(300);
    // Past RACKS_RETRY of core/sdk/src/driver/racks.rs, after which a failed rack lookup runs again.
    private static final Duration PAST_RETRY = Duration.ofMillis(1300);
    // Well above RACKS_REFRESH_BUDGET of core/sdk/src/driver/racks.rs, and well below the budget of a call.
    private static final Duration PAST_REFRESH_BUDGET = Duration.ofSeconds(2);
    // How long a paced node takes to answer a read, so a reader does not read without pause.
    private static final Duration PACE = Duration.ofMillis(10);

    @Test
    void shouldFetchFromTheInSyncReplicaInTheRackOfTheClient() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2), 2, List.of(0, 1, 2)))) {
            cluster.replica = request -> Response.success(OPERATION_NON_REPLICATED, sections(1, 0, 2, 0));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            List<FetchedMessages> sections = fetch(client, offsetsOf(1L, 2L), false);

            assertThat(sections).extracting(FetchedMessages::partitionId).containsExactly(1L, 2L);
            assertThat(cluster.replicaFetches).hasSize(1);
            assertThat(cluster.primaryFetches).isEmpty();
            assertThat(cluster.racksLookups).hasValue(1);
            assertThat(cluster.partitionsLookups).hasValue(1);
        }
    }

    @Test
    void shouldFetchFromThePrimaryWhatStoresOrReadsAStoredOffset() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            fetch(client, offsetsOf(1L), true);
            fetch(client, Map.of(1L, PollingStrategy.next()), false);

            assertThat(cluster.primaryFetches).hasSize(2);
            assertThat(cluster.replicaFetches).isEmpty();
            assertThat(cluster.racksLookups).hasValue(0);
        }
    }

    @Test
    void shouldFetchFromThePrimaryAndPauseTheReplicaAfterItFailedARead() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.replica = request -> Response.error(OPERATION_NON_REPLICATED, IggyErrorCode.ERROR.getCode());
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            assertThat(fetch(client, offsetsOf(1L), false))
                    .extracting(FetchedMessages::partitionId)
                    .containsExactly(1L);
            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.replicaFetches).hasSize(1);
            assertThat(cluster.primaryFetches).hasSize(2);
        }
    }

    /** A refused session on the replica says nothing of the replica, so it is not paused and a later read tries it. */
    @Test
    void shouldFetchFromThePrimaryWithoutPausingTheReplicaAfterASessionRefusal() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.replica = request -> Response.error(OPERATION_NON_REPLICATED, UNAUTHENTICATED);
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            fetch(client, offsetsOf(1L), false);
            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.replicaFetches).hasSize(2);
            assertThat(cluster.primaryFetches).hasSize(2);
        }
    }

    /** A stale-client eviction detaches the replica link and says nothing of the replica, so it is not paused. */
    @Test
    void shouldFetchFromThePrimaryAfterTheReplicaEvictsAStaleClient() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.replica = request -> Response.error(OPERATION_NON_REPLICATED, STALE_CLIENT);
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.replicaFetches).hasSize(1);
            assertThat(cluster.primaryFetches).hasSize(1);
        }
    }

    /** The replica serves one link only, so a client that waited for it to dial again would wait for the deadline. */
    @Test
    void shouldFetchFromThePrimaryAtOnceAndPauseAReplicaWhoseLinkIsDown() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.replica = fetch -> Response.successAndDisconnect(OPERATION_NON_REPLICATED, emptySections(fetch));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);
            fetch(client, offsetsOf(1L), false);
            cluster.served.get(1).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            // Lets the client see the closed link before the next read.
            Thread.sleep(HOLD.toMillis());

            fetch(client, offsetsOf(1L), false);
            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.replicaFetches).hasSize(1);
            assertThat(cluster.primaryFetches).hasSize(2);
        }
    }

    /** A raw FetchMessagesFromReplica goes where a raw FetchMessages goes: to the replica only in a rack. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldSendARawFetchFromReplicaAsARawFetch(boolean inRack) throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.replica = request -> Response.success(OPERATION_NON_REPLICATED, emptySections(request));
            AsyncIggyTcpClient client = cluster.signedIn(inRack ? RACK : null);

            for (int code : List.of(FETCH_CODE, FETCH_FROM_REPLICA_CODE)) {
                client.sendBinaryRequest(code, rawFetch(offsetsOf(1L))).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }

            assertThat(cluster.replicaFetches).hasSize(inRack ? 2 : 0);
            assertThat(cluster.primaryFetches).hasSize(inRack ? 0 : 2);
            assertThat(cluster.racksLookups).hasValue(inRack ? 1 : 0);
            assertThat(cluster.partitionsLookups).hasValue(inRack ? 1 : 0);
        }
    }

    @Test
    void shouldReadOnlyARefusedPartitionFromItsPrimaryAndKeepItsRoute() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2), 2, List.of(0, 1, 2)))) {
            cluster.replica = request -> Response.success(
                    OPERATION_NON_REPLICATED,
                    targetCount(request) == 2 ? sections(1, NOT_PRIMARY, 2, 0) : sections(2, 0));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            assertThat(fetch(client, offsetsOf(1L, 2L), false))
                    .extracting(FetchedMessages::status)
                    .containsExactly((long) NOT_PRIMARY, FetchedMessages.STATUS_OK);
            fetch(client, offsetsOf(1L, 2L), false);
            fetch(client, offsetsOf(2L), false);

            assertThat(cluster.replicaFetches).hasSize(2);
            assertThat(cluster.primaryFetches).hasSize(1);
            assertThat(cluster.routeLookups).containsExactlyInAnyOrder(1, 2);
        }
    }

    /**
     * A read that the replica in the rack serves never reaches the primary, so the primary never answers for the route,
     * which goes idle. The read and a grouping keep the idle route rather than looking it up again, while a route that
     * went stale is still looked up again.
     */
    @Test
    void shouldKeepAnIdleRouteForAReadOnTheReplicaInTheRack() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.replica = request -> Response.success(OPERATION_NON_REPLICATED, emptySections(request));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);
            AtomicLong clock = routeClock(client);
            fetch(client, offsetsOf(1L), false);

            clock.addAndGet(RouteWatch.ROUTE_IDLE_MAX_NANOS + 1);
            fetch(client, offsetsOf(1L), false);
            messages(client).readinessGroups(STREAM, TOPIC, List.of(1L)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(cluster.routeLookups).containsExactly(1);
            assertThat(cluster.replicaFetches).hasSize(2);
            assertThat(cluster.primaryFetches).isEmpty();
            pollRouter(client).mayHaveMoved(encodedTopic(), List.of(1L));
            fetch(client, offsetsOf(1L), false);
            assertThat(cluster.routeLookups).containsExactly(1, 1);
            assertThat(cluster.replicaFetches).hasSize(3);
        }
    }

    /** A read that goes to the primary looks the route up again once the primary has answered nothing for too long. */
    @ParameterizedTest
    @EnumSource(PrimaryRead.class)
    void shouldLookUpAnIdleRouteAgainForAReadOnThePrimary(PrimaryRead read) throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.replica = request -> Response.success(OPERATION_NON_REPLICATED, emptySections(request));
            AsyncIggyTcpClient client = cluster.signedIn(read.rack);
            AtomicLong clock = routeClock(client);
            fetch(client, offsetsOf(1L), read.commits);

            clock.addAndGet(RouteWatch.ROUTE_IDLE_MAX_NANOS + 1);
            fetch(client, offsetsOf(1L), read.commits);

            assertThat(cluster.routeLookups).containsExactly(1, 1);
            assertThat(cluster.primaryFetches).hasSize(2);
            assertThat(cluster.replicaFetches).isEmpty();
        }
    }

    /** As MAX_DEFERRED_REQUESTS in core/sdk/src/driver.rs, which replica reads share with fetches from primaries. */
    @Test
    void shouldHoldAFetchBackWhileReplicaReadsTakeEveryDeferredSlot() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            CountDownLatch held = new CountDownLatch(1);
            cluster.replica = request -> Response.success(OPERATION_NON_REPLICATED, emptySections(request));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);
            fetch(client, offsetsOf(1L), false);
            cluster.replica = request -> {
                try {
                    held.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                return Response.success(OPERATION_NON_REPLICATED, emptySections(request));
            };
            List<CompletableFuture<List<FetchedMessages>>> nearby = new ArrayList<>();
            for (int slot = 0; slot < DEFERRED_SLOTS; slot++) {
                nearby.add(messages(client).fetchMessages(STREAM, TOPIC, offsetsOf(1L), CONSUMER, COUNT, false, FETCH));
            }
            await(() -> cluster.replicaFetches.size() == 2);

            var queued = messages(client).fetchMessages(STREAM, TOPIC, offsetsOf(1L), CONSUMER, COUNT, true, FETCH);
            Thread.sleep(HOLD.toMillis());
            assertThat(queued).isNotDone();
            assertThat(cluster.primaryFetches).isEmpty();
            held.countDown();

            assertThat(queued.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).hasSize(1);
            CompletableFuture.allOf(nearby.toArray(CompletableFuture[]::new))
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(cluster.replicaFetches).hasSize(DEFERRED_SLOTS + 1);
            assertThat(cluster.primaryFetches).hasSize(1);
        }
    }

    @Test
    void shouldGroupThePartitionsOfOnePrimaryByTheNodeThatReadsThem() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2), 2, List.of(0, 2), 3, List.of(0, 1)))) {
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            assertThat(messages(client)
                            .readinessGroups(STREAM, TOPIC, List.of(1L, 2L, 3L))
                            .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .containsExactly(List.of(1L, 3L), List.of(2L));
        }
    }

    /**
     * Partitions 1 and 3 have their primary in the rack of the client. Until every primary is known, the sends also go
     * to the partitions of unknown primaries, and the first ones, with no local primary known, to every partition.
     */
    @Test
    void shouldSendBalancedMessagesToThePartitionsWhosePrimaryIsInTheRack() throws Exception {
        try (Cluster cluster = new Cluster(Map.of())) {
            cluster.primaries = new int[] {0, 1, 2, 1};
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            for (int sent = 0; sent < 10; sent++) {
                client.messages()
                        .sendMessages(STREAM, TOPIC, Partitioning.balanced(), List.of(Message.of("m")))
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }

            assertThat(cluster.sends).containsExactly(0L, 1L, 3L, 1L, 2L, 3L, 1L, 3L, 1L, 3L);
            assertThat(cluster.racksLookups).hasValue(1);
            assertThat(cluster.partitionsLookups).hasValue(0);
        }
    }

    /**
     * Partition 0 moves into the rack of the client, and a fetch of it gets NOT_PRIMARY, which marks its route stale.
     * The balanced sends take its primary as unknown at once, not only after the racks interval, so a send looks the
     * route up and learns that the partition is local.
     */
    @Test
    void shouldTakeTheStaleRouteOfAPartitionAsUnknownWhenSendingBalancedMessages() throws Exception {
        try (Cluster cluster = new Cluster(Map.of())) {
            cluster.primaries = new int[] {0, 1, 2, 1};
            cluster.primary = request -> Response.success(OPERATION_NON_REPLICATED, sections(0, NOT_PRIMARY));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);
            // Partition 0 first, so the partition count of the topic comes from a route that stays current.
            for (List<Long> partitions : List.of(List.of(0L), List.of(1L, 2L, 3L))) {
                messages(client)
                        .readinessGroups(STREAM, TOPIC, partitions)
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
            fetch(client, offsetsOf(0L), false);
            cluster.views = new int[] {1, 0, 0, 0};
            cluster.primaries = new int[] {1, 1, 2, 1};

            for (int sent = 0; sent < 4; sent++) {
                client.messages()
                        .sendMessages(STREAM, TOPIC, Partitioning.balanced(), List.of(Message.of("m")))
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }

            assertThat(cluster.sends).containsExactly(0L, 1L, 3L, 0L);
        }
    }

    /**
     * A reader reads partitions 1 to 3 from node 1 in the rack until partition 2 leaves the in-sync replicas there. The
     * reader groups its partitions again, so partitions 1 and 3 still read from node 1 and partition 2 from its primary,
     * rather than all three from the primary.
     */
    @Test
    void shouldRegroupAReaderWhosePartitionLostItsInSyncReplicaInTheRack() throws Exception {
        List<Integer> inRack = List.of(0, 1);
        try (Cluster cluster = new Cluster(Map.of(1, inRack, 2, inRack, 3, inRack))) {
            cluster.replica = paced(request -> Response.success(OPERATION_NON_REPLICATED, emptySections(request)));
            cluster.primary = paced(request -> Response.success(OPERATION_NON_REPLICATED, emptySections(request)));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);
            var reader = client.reader(STREAM, TOPIC, CONSUMER)
                    .partitions(List.of(1L, 2L, 3L))
                    .start(PollingStrategy.offset(BigInteger.ZERO))
                    .build()
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            try {
                await(() -> readAnyOf(cluster.replicaFetches, 0, List.of(1L, 2L, 3L)));

                rackCache(client)
                        .setTopic(TargetKey.of(encodedTopic()), Map.of(1L, inRack, 2L, List.of(0), 3L, inRack));
                int seen = cluster.replicaFetches.size();

                await(() -> readAnyOf(cluster.replicaFetches, seen, List.of(1L, 3L)));
                await(() -> readAnyOf(cluster.primaryFetches, 0, List.of(2L)));
            } finally {
                reader.closeAsync().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
        }
    }

    /**
     * A group fetch reads the ownership of the group, which only the primary holds, so it never goes to a replica,
     * typed or raw, and leaves the replica to the reads that it can serve.
     */
    @Test
    void shouldKeepAGroupFetchOnThePrimary() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.replica = request -> consumerKind(request) == Consumer.Kind.Consumer.asCode()
                    ? Response.success(OPERATION_NON_REPLICATED, emptySections(request))
                    : Response.error(OPERATION_NON_REPLICATED, IggyErrorCode.INVALID_COMMAND.getCode());
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            fetch(client, GROUP, offsetsOf(1L), false);
            client.sendBinaryRequest(FETCH_CODE, rawFetch(GROUP, offsetsOf(1L)))
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.primaryFetches)
                    .extracting(AsyncIggyTcpClientRackAwareTest::consumerKind)
                    .containsExactly(Consumer.Kind.ConsumerGroup.asCode(), Consumer.Kind.ConsumerGroup.asCode());
            assertThat(cluster.replicaFetches)
                    .extracting(AsyncIggyTcpClientRackAwareTest::consumerKind)
                    .containsExactly(Consumer.Kind.Consumer.asCode());
        }
    }

    /** A replica that took a read and never answered it by the deadline stops taking reads, as one that failed it. */
    @Test
    void shouldPauseAReplicaThatTookAReadAndNeverAnsweredIt() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.replica = request -> Response.noReply();
            AsyncIggyTcpClient client = cluster.signedIn(RACK);
            var unanswered =
                    messages(client).fetchMessages(STREAM, TOPIC, offsetsOf(1L), CONSUMER, COUNT, false, SHORT_FETCH);
            assertThatThrownBy(() -> unanswered.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .isInstanceOf(ExecutionException.class);

            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.replicaFetches).hasSize(1);
            assertThat(cluster.primaryFetches).hasSize(1);
        }
    }

    /**
     * The primary refuses the topic or the user as the replica does, so such a refusal pauses the partitions of the
     * read and leaves the replica to the other partitions.
     */
    @ParameterizedTest
    @EnumSource(
            value = IggyErrorCode.class,
            names = {"UNAUTHORIZED", "STREAM_ID_NOT_FOUND", "STREAM_NAME_NOT_FOUND", "TOPIC_ID_NOT_FOUND"})
    void shouldPauseOnlyThePartitionsOfAReadThatTheReplicaRefusesForItsTopic(IggyErrorCode refusal) throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2), 2, List.of(0, 1, 2)))) {
            cluster.replica = request -> firstTarget(request) == 1
                    ? Response.error(OPERATION_NON_REPLICATED, refusal.getCode())
                    : Response.success(OPERATION_NON_REPLICATED, emptySections(request));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            fetch(client, offsetsOf(1L), false);
            fetch(client, offsetsOf(2L), false);
            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.replicaFetches)
                    .extracting(AsyncIggyTcpClientRackAwareTest::firstTarget)
                    .containsExactly(1, 2);
            assertThat(cluster.primaryFetches)
                    .extracting(AsyncIggyTcpClientRackAwareTest::firstTarget)
                    .containsExactly(1, 1);
        }
    }

    /** A failed lookup of the racks of the nodes or of the in-sync replicas runs again after a second, not 30. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldLookTheRacksUpAgainSoonAfterAFailedLookup(boolean nodesFail) throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.replica = request -> Response.success(OPERATION_NON_REPLICATED, emptySections(request));
            if (nodesFail) {
                cluster.racks = failingOnce(cluster.racks);
            } else {
                cluster.partitions = failingOnce(cluster.partitions);
            }
            AsyncIggyTcpClient client = cluster.signedIn(RACK);
            fetch(client, offsetsOf(1L), false);
            Thread.sleep(PAST_RETRY.toMillis());

            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.primaryFetches).hasSize(1);
            assertThat(cluster.replicaFetches).hasSize(1);
            assertThat(cluster.racksLookups).hasValue(nodesFail ? 2 : 1);
            assertThat(cluster.partitionsLookups).hasValue(nodesFail ? 1 : 2);
        }
    }

    /** A silent metadata primary delays a read by the lookup budget only, and the read uses the last known racks. */
    @Test
    void shouldFetchWithTheLastKnownRacksWhileTheRackLookupGetsNoReply() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.racks = request -> Response.noReply();
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            messages(client)
                    .fetchMessages(STREAM, TOPIC, offsetsOf(1L), CONSUMER, COUNT, false, FETCH)
                    .get(PAST_REFRESH_BUDGET.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(cluster.primaryFetches).hasSize(1);
            assertThat(cluster.replicaFetches).isEmpty();
        }
    }

    @Test
    void shouldSendBalancedMessagesWhileTheRackLookupGetsNoReply() throws Exception {
        try (Cluster cluster = new Cluster(Map.of())) {
            cluster.racks = request -> Response.noReply();
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            client.messages()
                    .sendMessages(STREAM, TOPIC, Partitioning.balanced(), List.of(Message.of("m")))
                    .get(PAST_REFRESH_BUDGET.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(cluster.sends).hasSize(1);
        }
    }

    /** Without a node in the rack of the client every read goes to a primary, so no in-sync replica decides one. */
    @Test
    void shouldSkipTheInSyncListingForARackThatNoNodeHas() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.racks = request ->
                    Response.success(OPERATION_NON_REPLICATED, nodeRacks(0, "zone-b", 1, "zone-c", 2, "zone-c"));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);

            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.primaryFetches).hasSize(1);
            assertThat(cluster.racksLookups).hasValue(1);
            assertThat(cluster.partitionsLookups).hasValue(0);
        }
    }

    /** A missing permission is no transient failure: a user sees it at warn, and it waits the whole interval. */
    @Test
    void shouldWarnAndKeepTheIntervalWhenTheClientMayNotListTheInSyncReplicas() throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(RackRouting.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            cluster.partitions =
                    request -> Response.error(OPERATION_NON_REPLICATED, IggyErrorCode.UNAUTHORIZED.getCode());
            AsyncIggyTcpClient client = cluster.signedIn(RACK);
            fetch(client, offsetsOf(1L), false);
            Thread.sleep(PAST_RETRY.toMillis());

            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.primaryFetches).hasSize(2);
            assertThat(cluster.partitionsLookups).hasValue(1);
            assertThat(appender.list)
                    .filteredOn(event -> event.getLevel() == Level.WARN)
                    .extracting(ILoggingEvent::getFormattedMessage)
                    .singleElement()
                    .asString()
                    .contains("read_topic");
        } finally {
            logger.detachAppender(appender);
        }
    }

    /** A read that its caller cancels leaves its rack lookup to run on, so the next read uses what it found. */
    @Test
    void shouldReadWithTheRacksThatTheLookupOfACancelledReadFound() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)))) {
            CountDownLatch released = new CountDownLatch(1);
            RequestHandler racks = cluster.racks;
            cluster.racks = request -> {
                try {
                    released.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                return racks.handle(request);
            };
            cluster.replica = request -> Response.success(OPERATION_NON_REPLICATED, emptySections(request));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);
            var cancelled = messages(client).fetchMessages(STREAM, TOPIC, offsetsOf(1L), CONSUMER, COUNT, false, FETCH);
            await(() -> cluster.racksLookups.get() == 1);
            cancelled.cancel(false);
            released.countDown();
            await(() -> cluster.partitionsLookups.get() == 1);
            // Lets the client read the in-sync replicas that the node sent.
            Thread.sleep(HOLD.toMillis());

            fetch(client, offsetsOf(1L), false);

            assertThat(cluster.replicaFetches).hasSize(1);
            assertThat(cluster.racksLookups).hasValue(1);
        }
    }

    /**
     * A read whose call started before the caller signed out and in as another user reaches its replica after the
     * sign-in ended the pending calls. It ends with 40, and no fetch goes out under the session of that user.
     */
    @Test
    void shouldEndARackReadWith40WhenTheCallerSignedInAgainAfterItStarted() throws Exception {
        try (Cluster cluster = new Cluster(Map.of(1, List.of(0, 1, 2)), 2)) {
            cluster.replica = request -> Response.success(OPERATION_NON_REPLICATED, emptySections(request));
            AsyncIggyTcpClient client = cluster.signedIn(RACK);
            var started = messages(client).startCall();
            client.users().logout().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            client.users().login("bob", "bob-password").get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            // The link of the new session to the replica is open, and the racks and the route are known, so only the
            // call itself keeps the read off the replica.
            client.sendBinaryRequestToReplica(GET_STATS_CODE, new byte[0], 1)
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            messages(client).readinessGroups(STREAM, TOPIC, List.of(1L)).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            var read = messages(client)
                    .fetchMessages(STREAM, TOPIC, offsetsOf(1L), CONSUMER, COUNT, false, FETCH, started);

            assertThatThrownBy(() -> read.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                    .cause()
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(UNAUTHENTICATED));
            assertThat(cluster.replicaFetches).isEmpty();
            assertThat(cluster.primaryFetches).isEmpty();
            fetch(client, offsetsOf(1L), false);
            assertThat(cluster.replicaFetches).hasSize(1);
        }
    }

    private static List<FetchedMessages> fetch(
            AsyncIggyTcpClient client, Map<Long, PollingStrategy> targets, boolean autoCommit) throws Exception {
        return fetch(client, CONSUMER, targets, autoCommit);
    }

    private static List<FetchedMessages> fetch(
            AsyncIggyTcpClient client, Consumer consumer, Map<Long, PollingStrategy> targets, boolean autoCommit)
            throws Exception {
        return messages(client)
                .fetchMessages(STREAM, TOPIC, targets, consumer, COUNT, autoCommit, FETCH)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + TIMEOUT.toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime() - end).isNegative();
            Thread.sleep(10);
        }
    }

    /** The body of a fetch of {@code targets} by the consumer that does not commit. */
    private static byte[] rawFetch(Map<Long, PollingStrategy> targets) {
        return rawFetch(CONSUMER, targets);
    }

    private static byte[] rawFetch(Consumer consumer, Map<Long, PollingStrategy> targets) {
        return PollPayloads.takeBytes(FetchMessages.payload(
                PollPayloads.takeBytes(BytesSerializer.toBytes(consumer)),
                encodedTopic(),
                targets,
                COUNT,
                false,
                FETCH));
    }

    /** The encoded stream and topic identifiers of every request of these tests. */
    private static byte[] encodedTopic() {
        ByteBuf topic = BytesSerializer.toBytes(STREAM);
        ByteBuf topicId = BytesSerializer.toBytes(TOPIC);
        try {
            topic.writeBytes(topicId);
        } finally {
            topicId.release();
        }
        return PollPayloads.takeBytes(topic);
    }

    /** The rack cache of {@code client}, which a test fills as a rack lookup does. */
    private static RackCache rackCache(AsyncIggyTcpClient client) throws ReflectiveOperationException {
        Field cache = RackRouting.class.getDeclaredField("cache");
        cache.setAccessible(true);
        return (RackCache) cache.get(pollRouter(client).racks());
    }

    private static PollRouter pollRouter(AsyncIggyTcpClient client) throws ReflectiveOperationException {
        Field router = AsyncIggyTcpClient.class.getDeclaredField("pollRouter");
        router.setAccessible(true);
        return (PollRouter) router.get(client);
    }

    /**
     * A clock that only the test moves for the idle check of the routes of {@code client}, which keeps the default
     * limits. Set before the first lookup, as a lookup stamps its route with this clock.
     */
    private static AtomicLong routeClock(AsyncIggyTcpClient client) throws ReflectiveOperationException {
        AtomicLong clock = new AtomicLong();
        pollRouter(client)
                .configureRouteWatch(
                        Duration.ofNanos(RouteWatch.ROUTE_IDLE_MAX_NANOS),
                        Duration.ofNanos(RouteWatch.ROUTE_PROGRESS_INTERVAL_NANOS),
                        clock::get);
        return clock;
    }

    /** Whether a fetch in {@code fetches} from index {@code from} on read exactly {@code partitions}, in order. */
    private static boolean readAnyOf(List<Request> fetches, int from, List<Long> partitions) {
        return fetches.stream()
                .skip(from)
                .anyMatch(fetch -> targetPartitions(fetch).equals(partitions));
    }

    /** Answers as {@code handler} does after a short pause, as a node that waits a moment for new messages. */
    private static RequestHandler paced(RequestHandler handler) {
        return request -> {
            try {
                Thread.sleep(PACE.toMillis());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            return handler.handle(request);
        };
    }

    private static Map<Long, PollingStrategy> offsetsOf(long... partitions) {
        Map<Long, PollingStrategy> targets = new LinkedHashMap<>();
        for (long partition : partitions) {
            targets.put(partition, PollingStrategy.offset(BigInteger.ZERO));
        }
        return targets;
    }

    /** A fetch reply of the partition and status pairs in {@code sections}, with no records. */
    private static ByteBuf sections(int... sections) {
        ByteBuf reply = Unpooled.buffer().writeIntLE(sections.length / 2);
        for (int index = 0; index < sections.length; index += 2) {
            reply.writeIntLE(sections[index])
                    .writeIntLE(sections[index + 1])
                    .writeLongLE(0)
                    .writeIntLE(0)
                    .writeZero(PartitionContext.ENCODED_SIZE)
                    .writeLongLE(0)
                    .writeIntLE(0);
        }
        return reply;
    }

    /** A fetch reply with one empty section for each target of {@code fetch}. */
    private static ByteBuf emptySections(Request fetch) {
        List<Long> partitions = targetPartitions(fetch);
        int[] pairs = new int[2 * partitions.size()];
        for (int index = 0; index < partitions.size(); index++) {
            pairs[2 * index] = Math.toIntExact(partitions.get(index));
        }
        return sections(pairs);
    }

    /** The partitions of the targets of {@code fetch}, in their order. */
    private static List<Long> targetPartitions(Request fetch) {
        ByteBuffer body = ByteBuffer.wrap(fetch.body()).order(ByteOrder.LITTLE_ENDIAN);
        int first = FETCH_LIMITS + FetchMessages.LIMITS_BYTES;
        List<Long> partitions = new ArrayList<>();
        for (int index = 0; index < targetCount(fetch); index++) {
            partitions.add(Integer.toUnsignedLong(body.getInt(first + index * FetchMessages.TARGET_BYTES)));
        }
        return partitions;
    }

    /** The partition of the first target of {@code fetch}. */
    private static int firstTarget(Request fetch) {
        return ByteBuffer.wrap(fetch.body())
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt(FETCH_LIMITS + FetchMessages.LIMITS_BYTES);
    }

    /** The kind of the consumer of {@code fetch}, which leads its body. */
    private static int consumerKind(Request fetch) {
        return Byte.toUnsignedInt(fetch.body()[0]);
    }

    /** Answers the first request with a generic error, and every later one as {@code handler} does. */
    private static RequestHandler failingOnce(RequestHandler handler) {
        AtomicBoolean failed = new AtomicBoolean();
        return request -> failed.compareAndSet(false, true)
                ? Response.error(OPERATION_NON_REPLICATED, IggyErrorCode.ERROR.getCode())
                : handler.handle(request);
    }

    private static int targetCount(Request fetch) {
        return ByteBuffer.wrap(fetch.body())
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt(FETCH_LIMITS + FetchMessages.TARGETS_COUNT_OFFSET);
    }

    /** A page of GetPartitions with the partitions of {@code inSync}, each a member of the nodes in sync with it. */
    private static ByteBuf partitionsPage(Map<Integer, List<Integer>> inSync) {
        ByteBuf page = Unpooled.buffer().writeByte(0).writeIntLE(inSync.size());
        inSync.forEach((partition, members) -> {
            page.writeIntLE(partition)
                    .writeLongLE(0)
                    .writeIntLE(0)
                    .writeLongLE(0)
                    .writeLongLE(0)
                    .writeLongLE(0)
                    .writeZero(PartitionContext.ENCODED_SIZE);
            for (int list = 0; list < 2; list++) {
                page.writeByte(members.size());
                members.forEach(page::writeByte);
            }
        });
        return page;
    }

    /** A route of a topic of four partitions in {@code view} of its partition. */
    private static ByteBuf route(int primary, int view) {
        return Unpooled.buffer()
                .writeLongLE(1)
                .writeLongLE(1)
                .writeIntLE(view)
                .writeIntLE(4)
                .writeByte(primary);
    }

    /** A read that goes to the primary of its partition. */
    private enum PrimaryRead {
        /** Of a client without a rack. */
        NO_RACK(null, false),
        /** Of a client in a rack that no node has. */
        OTHER_RACK("zone-d", false),
        /** Of a client in the rack of the replica, storing the offset that it reads, which only the primary holds. */
        COMMITTING(RACK, true);

        private final String rack;
        private final boolean commits;

        PrimaryRead(String rack, boolean commits) {
            this.rack = rack;
            this.commits = commits;
        }
    }

    /** Three mock nodes and what each of them got. */
    private static final class Cluster implements AutoCloseable {
        private final List<Request> primaryFetches = new CopyOnWriteArrayList<>();
        private final List<Request> replicaFetches = new CopyOnWriteArrayList<>();
        private final List<Integer> routeLookups = new CopyOnWriteArrayList<>();
        private final List<Long> sends = new CopyOnWriteArrayList<>();
        private final AtomicInteger racksLookups = new AtomicInteger();
        private final AtomicInteger partitionsLookups = new AtomicInteger();
        private final ServerSocket leader;
        private final ServerSocket first;
        private final ServerSocket second;
        private final List<CompletableFuture<Void>> served;
        private volatile RequestHandler replica = AsyncIggyTcpClientFetchMessagesTest::unexpected;
        private volatile RequestHandler primary =
                request -> Response.success(OPERATION_NON_REPLICATED, emptySections(request));
        private volatile RequestHandler racks =
                request -> Response.success(OPERATION_NON_REPLICATED, nodeRacks(0, "zone-b", 1, RACK, 2, "zone-c"));
        private volatile RequestHandler partitions;
        private volatile int[] primaries = {0, 0, 0, 0};
        private volatile int[] views = {0, 0, 0, 0};
        private AsyncIggyTcpClient client;

        Cluster(Map<Integer, List<Integer>> inSync) throws Exception {
            this(inSync, 1);
        }

        /** A cluster whose node 1 serves {@code replicaLinks} links one after another, a new one after a sign-in. */
        Cluster(Map<Integer, List<Integer>> inSync, int replicaLinks) throws Exception {
            InetAddress loopback = InetAddress.getLoopbackAddress();
            leader = new ServerSocket(0, 4, loopback);
            first = new ServerSocket(0, 4, loopback);
            second = new ServerSocket(0, 4, loopback);
            partitions = request -> Response.success(OPERATION_NON_REPLICATED, partitionsPage(inSync));
            Supplier<ByteBuf> metadata = () -> threeNodeMetadata(
                    leader.getLocalPort(), first.getLocalPort(), second.getLocalPort(), leader.getLocalPort());
            served = List.of(
                    node(leader, metadata, this::leader),
                    node(
                            first,
                            replicaLinks,
                            metadata,
                            request -> request.is(FETCH_FROM_REPLICA_CODE, OPERATION_NON_REPLICATED)
                                    ? replicaFetch(request)
                                    : send(request)),
                    node(second, metadata, this::send));
        }

        AsyncIggyTcpClient signedIn(String rack) throws Exception {
            client = AsyncIggyTcpClient.builder()
                    .host(leader.getInetAddress().getHostAddress())
                    .port(leader.getLocalPort())
                    .credentials("configured-user", "configured-password")
                    .requestTimeout(Duration.ofSeconds(2))
                    .heartbeatInterval(Duration.ofMinutes(1))
                    .clientRack(rack)
                    .build();
            client.connect().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            client.login().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            return client;
        }

        private Response leader(Request request) {
            if (request.operation() == VsrOperation.LOGOUT) {
                return Response.success(VsrOperation.LOGOUT, Unpooled.EMPTY_BUFFER);
            }
            if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                int partition = lastInt(request.body());
                routeLookups.add(partition);
                return Response.success(OPERATION_NON_REPLICATED, route(primaries[partition], views[partition]));
            }
            if (request.is(GET_NODE_RACKS_CODE, OPERATION_NON_REPLICATED)) {
                racksLookups.incrementAndGet();
                return racks.handle(request);
            }
            if (request.is(GET_PARTITIONS_CODE, OPERATION_NON_REPLICATED)) {
                partitionsLookups.incrementAndGet();
                return partitions.handle(request);
            }
            if (request.is(FETCH_CODE, OPERATION_NON_REPLICATED)) {
                primaryFetches.add(request);
                return primary.handle(request);
            }
            return send(request);
        }

        private Response replicaFetch(Request request) {
            replicaFetches.add(request);
            return replica.handle(request);
        }

        private Response send(Request request) {
            // A read that its caller or its deadline gave up cancels on the node that holds it.
            if (request.is(CANCEL_CODE, OPERATION_NON_REPLICATED)) {
                return Response.noReply();
            }
            if (request.is(GET_STATS_CODE, OPERATION_NON_REPLICATED)) {
                return Response.success(OPERATION_NON_REPLICATED, Unpooled.EMPTY_BUFFER);
            }
            if (request.operation() != OPERATION_SEND_MESSAGES) {
                return unexpected(request);
            }
            sends.add(Integer.toUnsignedLong(ByteBuffer.wrap(request.body())
                    .order(ByteOrder.LITTLE_ENDIAN)
                    .getInt(SEND_PARTITION_OFFSET)));
            return Response.success(OPERATION_SEND_MESSAGES, Unpooled.EMPTY_BUFFER);
        }

        @Override
        public void close() throws Exception {
            try {
                if (client != null) {
                    client.close().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                }
                CompletableFuture.allOf(served.toArray(CompletableFuture[]::new))
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } finally {
                leader.close();
                first.close();
                second.close();
            }
        }
    }
}
