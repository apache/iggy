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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Request;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.RequestHandler;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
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
import org.junit.jupiter.params.provider.ValueSource;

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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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
    private static final int OPERATION_SEND_MESSAGES = 160;
    // The partition id of a send to a numeric stream and topic, after the metadata length and both identifiers.
    private static final int SEND_PARTITION_OFFSET = 18;
    private static final int NOT_PRIMARY = IggyErrorCode.NOT_PRIMARY.getCode();
    private static final int UNAUTHENTICATED = IggyErrorCode.UNAUTHENTICATED.getCode();
    private static final int STALE_CLIENT = IggyErrorCode.STALE_CLIENT.getCode();
    // The group consumer, stream and topic of numeric ids that lead a fetch, which its limits follow.
    private static final int FETCH_LIMITS = 19;
    private static final long COUNT = 100;
    private static final StreamId STREAM = StreamId.of(1L);
    private static final TopicId TOPIC = TopicId.of(1L);
    private static final Consumer GROUP = Consumer.group(ConsumerId.of(7L));
    private static final DeferredPollOptions FETCH = DeferredPollOptions.defaults();
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    // MAX_DEFERRED_REQUESTS of PollRouter.
    private static final int DEFERRED_SLOTS = 64;
    // Long enough for a fetch that skipped admission to reach the primary.
    private static final Duration HOLD = Duration.ofMillis(300);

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
                nearby.add(messages(client).fetchMessages(STREAM, TOPIC, offsetsOf(1L), GROUP, COUNT, false, FETCH));
            }
            await(() -> cluster.replicaFetches.size() == 2);

            var queued = messages(client).fetchMessages(STREAM, TOPIC, offsetsOf(1L), GROUP, COUNT, true, FETCH);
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

    private static List<FetchedMessages> fetch(
            AsyncIggyTcpClient client, Map<Long, PollingStrategy> targets, boolean autoCommit) throws Exception {
        return messages(client)
                .fetchMessages(STREAM, TOPIC, targets, GROUP, COUNT, autoCommit, FETCH)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + TIMEOUT.toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime() - end).isNegative();
            Thread.sleep(10);
        }
    }

    /** The body of a fetch of {@code targets} by the group consumer that does not commit. */
    private static byte[] rawFetch(Map<Long, PollingStrategy> targets) {
        ByteBuf topic = BytesSerializer.toBytes(STREAM);
        ByteBuf topicId = BytesSerializer.toBytes(TOPIC);
        try {
            topic.writeBytes(topicId);
        } finally {
            topicId.release();
        }
        return PollRouter.takeBytes(FetchMessages.payload(
                PollRouter.takeBytes(BytesSerializer.toBytes(GROUP)),
                PollRouter.takeBytes(topic),
                targets,
                COUNT,
                false,
                FETCH));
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
        ByteBuffer body = ByteBuffer.wrap(fetch.body()).order(ByteOrder.LITTLE_ENDIAN);
        int first = FETCH_LIMITS + FetchMessages.LIMITS_BYTES;
        int[] pairs = new int[2 * targetCount(fetch)];
        for (int index = 0; index < targetCount(fetch); index++) {
            pairs[2 * index] = body.getInt(first + index * FetchMessages.TARGET_BYTES);
        }
        return sections(pairs);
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

    /** A route of a topic of four partitions. */
    private static ByteBuf route(int primary) {
        return Unpooled.buffer()
                .writeLongLE(1)
                .writeLongLE(1)
                .writeIntLE(0)
                .writeIntLE(4)
                .writeByte(primary);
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
        private volatile int[] primaries = {0, 0, 0, 0};
        private AsyncIggyTcpClient client;

        Cluster(Map<Integer, List<Integer>> inSync) throws Exception {
            InetAddress loopback = InetAddress.getLoopbackAddress();
            leader = new ServerSocket(0, 4, loopback);
            first = new ServerSocket(0, 4, loopback);
            second = new ServerSocket(0, 4, loopback);
            Supplier<ByteBuf> metadata = () -> threeNodeMetadata(
                    leader.getLocalPort(), first.getLocalPort(), second.getLocalPort(), leader.getLocalPort());
            served = List.of(
                    node(leader, metadata, request -> leader(request, inSync)),
                    node(
                            first,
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

        private Response leader(Request request, Map<Integer, List<Integer>> inSync) {
            if (request.is(GET_PARTITION_ROUTE_CODE, OPERATION_NON_REPLICATED)) {
                int partition = lastInt(request.body());
                routeLookups.add(partition);
                return Response.success(OPERATION_NON_REPLICATED, route(primaries[partition]));
            }
            if (request.is(GET_NODE_RACKS_CODE, OPERATION_NON_REPLICATED)) {
                racksLookups.incrementAndGet();
                return Response.success(OPERATION_NON_REPLICATED, nodeRacks(0, "zone-b", 1, RACK, 2, "zone-c"));
            }
            if (request.is(GET_PARTITIONS_CODE, OPERATION_NON_REPLICATED)) {
                partitionsLookups.incrementAndGet();
                return Response.success(OPERATION_NON_REPLICATED, partitionsPage(inSync));
            }
            if (request.is(FETCH_CODE, OPERATION_NON_REPLICATED)) {
                primaryFetches.add(request);
                return Response.success(OPERATION_NON_REPLICATED, emptySections(request));
            }
            return send(request);
        }

        private Response replicaFetch(Request request) {
            replicaFetches.add(request);
            return replica.handle(request);
        }

        private Response send(Request request) {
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
