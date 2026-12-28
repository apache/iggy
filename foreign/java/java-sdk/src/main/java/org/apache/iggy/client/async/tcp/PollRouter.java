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
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.client.async.tcp.vsr.VsrHeaders;
import org.apache.iggy.client.async.tcp.vsr.VsrOperation;
import org.apache.iggy.client.async.tcp.vsr.VsrRequestEncoder;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.cluster.ClusterNodeRole;
import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.exception.IggyConnectionException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.PollingKind;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.partition.PartitionRoute;
import org.apache.iggy.serde.BytesSerializer;
import org.apache.iggy.serde.CommandCode;

import java.io.IOException;
import java.math.BigInteger;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Routes partition requests through shared-session connections to their primary,
 * keeping the membership-owning coordinator separate.
 * Only explicit non-admission permits rerouting.
 */
final class PollRouter {
    static final int POLL_PARAMETERS_BYTES = 14;
    // A deferred poll ends with [wait_us u64][min_count u32][max_bytes u32][request_timeout_us u64].
    static final int DEFERRED_PARAMETERS_BYTES = 2 * Long.BYTES + 2 * Integer.BYTES;

    static final Duration POLL_TIMEOUT = Duration.ofSeconds(30);
    static final int MAX_CONCURRENT_DIALS = 4;
    static final long RETRY_INTERVAL_MILLIS = 50;
    // Deferred polls and fetches together, as MAX_DEFERRED_REQUESTS in core/sdk/src/driver.rs.
    private static final int MAX_DEFERRED_REQUESTS = 64;
    private static final int MAX_ROUTE_LOOKUPS_IN_FLIGHT = 16;

    private static final int DEFERRED_MIN_COUNT_OFFSET = Long.BYTES;
    private static final int DEFERRED_MAX_BYTES_OFFSET = Long.BYTES + Integer.BYTES;
    private static final int DEFERRED_TIMEOUT_OFFSET = Long.BYTES + 2 * Integer.BYTES;

    private static final int MAX_CONNECTIONS = 256;
    private static final int MAX_PENDING_POLLS = 4096;
    private static final long MAX_RETRY_INTERVAL_MILLIS = 1000;
    private static final long MAX_REDIAL_MILLIS = 2000;

    private final Supplier<AsyncTcpConnection> coordinator;
    private final Function<ConnectionInfo, AsyncTcpConnection> connectData;
    private final Duration pollTimeout;
    private final PartitionRoutes routes = new PartitionRoutes();
    private Supplier<ConnectionInfo> coordinatorEndpoint;
    private ConnectionInfo configuredEndpoint;
    private int activeDials;
    private long topologyGeneration;
    private final Map<ConnectionInfo, Slot> connections = new HashMap<>();
    private final Set<Poll> pending = new HashSet<>();
    private final Set<Poll> deferredWaiting = new LinkedHashSet<>();
    private int activeDeferredPolls;
    private volatile int rosterSize;
    private boolean clustered;
    private final RosterRefresh rosterRefresh = new RosterRefresh(this::observeTopology);
    private final NavigableMap<Integer, ConnectionInfo> replicas = new TreeMap<>();
    // Read without the monitor: a slot opens its link under the slot monitor, and the client reads this there to size
    // the dial timeout.
    private volatile ConnectionInfo metadataPrimary;
    private final RackRouting racks;

    PollRouter(Supplier<AsyncTcpConnection> coordinator, Function<ConnectionInfo, AsyncTcpConnection> connectData) {
        this(coordinator, connectData, POLL_TIMEOUT);
    }

    PollRouter(
            Supplier<AsyncTcpConnection> coordinator,
            Function<ConnectionInfo, AsyncTcpConnection> connectData,
            Duration pollTimeout) {
        this.coordinator = coordinator;
        this.connectData = connectData;
        this.pollTimeout = pollTimeout;
        this.racks = new RackRouting(coordinator, this);
    }

    RackRouting racks() {
        return racks;
    }

    void coordinatorEndpoint(Supplier<ConnectionInfo> endpoint) {
        coordinatorEndpoint = endpoint;
    }

    void configuredEndpoint(ConnectionInfo endpoint) {
        configuredEndpoint = endpoint;
    }

    synchronized boolean ownsConnection(AsyncTcpConnection connection) {
        return connections.values().stream().anyMatch(slot -> slot.connection == connection);
    }

    CompletableFuture<AsyncTcpConnection> connectionFor(ConnectionInfo endpoint, long deadline) {
        Route route = attachmentRoute(endpoint);
        Slot slot = slotFor(endpoint);
        // A close of the slot during its bind clears the link, and the bind can still end without an error.
        return slot.prepare(route, deadline).thenApply(ignored -> {
            AsyncTcpConnection prepared = slot.connection;
            if (prepared == null) {
                throw notAccepted();
            }
            return prepared;
        });
    }

    private Route attachmentRoute(ConnectionInfo endpoint) {
        AsyncTcpConnection parent = coordinator.get();
        long[] identity = parent.sessionIdentity();
        return new Route(
                endpoint,
                new Attachment(identity[0], identity[1], identity[2], parent.metadataWatermark()),
                parent,
                parent.sessionOwner().generation(),
                parent.bindSecret(),
                PartitionContext.EMPTY,
                0,
                false,
                -1,
                BigInteger.ZERO,
                0,
                0,
                0,
                false,
                null,
                new RouteConfirmation(System.nanoTime()));
    }

    private void maintain(ConnectionInfo endpoint, Slot slot, long generation, long delay) {
        synchronized (this) {
            if (generation != topologyGeneration || connections.get(endpoint) != slot) {
                return;
            }
            slot.maintenance = coordinator
                    .get()
                    .eventLoop()
                    .schedule(
                            () -> {
                                synchronized (PollRouter.this) {
                                    if (generation != topologyGeneration || connections.get(endpoint) != slot) {
                                        return;
                                    }
                                }
                                CompletableFuture<Void> ready;
                                try {
                                    ready = slot.prepare(
                                            attachmentRoute(endpoint),
                                            System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(MAX_REDIAL_MILLIS));
                                } catch (RuntimeException error) {
                                    ready = CompletableFuture.failedFuture(error);
                                }
                                ready.whenComplete((ignored, error) -> {
                                    long next = error == null
                                            ? MAX_REDIAL_MILLIS
                                            : Math.min(MAX_REDIAL_MILLIS, Math.max(RETRY_INTERVAL_MILLIS, delay * 2));
                                    maintain(
                                            endpoint,
                                            slot,
                                            generation,
                                            Math.min(
                                                    MAX_REDIAL_MILLIS,
                                                    next
                                                            + ThreadLocalRandom.current()
                                                                    .nextLong(RETRY_INTERVAL_MILLIS)));
                                });
                            },
                            delay,
                            TimeUnit.MILLISECONDS);
        }
    }

    private CompletableFuture<Void> beforeDeadline(CompletableFuture<Void> source, long deadline) {
        if (source.isDone()) {
            return source;
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        var timer = coordinator
                .get()
                .eventLoop()
                .schedule(
                        () -> result.completeExceptionally(notAccepted()),
                        Math.max(0, deadline - System.nanoTime()),
                        TimeUnit.NANOSECONDS);
        source.whenComplete((ignored, error) -> {
            if (error == null) {
                result.complete(null);
            } else {
                result.completeExceptionally(error);
            }
        });
        result.whenComplete((ignored, error) -> timer.cancel(false));
        return result;
    }

    private CompletableFuture<Void> dial(AsyncTcpConnection data, long deadline) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        dialWhenAvailable(data, deadline, result);
        return result;
    }

    private void dialWhenAvailable(AsyncTcpConnection data, long deadline, CompletableFuture<Void> result) {
        if (result.isDone()) {
            return;
        }
        // Outside the monitor: the waiters of the dial fail inline, and they take the slot, poll and client monitors.
        if (deadline - System.nanoTime() <= 0) {
            result.completeExceptionally(notAccepted());
            return;
        }
        synchronized (this) {
            if (activeDials >= MAX_CONCURRENT_DIALS) {
                coordinator
                        .get()
                        .eventLoop()
                        .schedule(
                                () -> dialWhenAvailable(data, deadline, result),
                                RETRY_INTERVAL_MILLIS,
                                TimeUnit.MILLISECONDS);
                return;
            }
            activeDials++;
        }
        data.connect().whenComplete((ignored, error) -> {
            synchronized (this) {
                activeDials--;
            }
            if (error == null) {
                result.complete(null);
            } else {
                result.completeExceptionally(error);
            }
        });
    }

    synchronized void clearBindings() {
        connections.values().forEach(slot -> slot.attachment = null);
    }

    CompletableFuture<ByteBuf> poll(ByteBuf payload, Optional<PartitionContext> context) {
        return partitionRequest(CommandCode.Messages.POLL.getValue(), payload, context);
    }

    long operationDeadline() {
        return System.nanoTime() + pollTimeout.toNanos();
    }

    CompletableFuture<ByteBuf> partitionRequest(int command, ByteBuf payload, Optional<PartitionContext> context) {
        return partitionRequest(command, payload, context, operationDeadline());
    }

    CompletableFuture<ByteBuf> partitionRequest(
            int command, ByteBuf payload, Optional<PartitionContext> context, long deadline) {
        return partitionRequest(command, payload, context, deadline, startCall());
    }

    CompletableFuture<ByteBuf> partitionRequest(
            int command,
            ByteBuf payload,
            Optional<PartitionContext> context,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state) {
        try {
            byte[] query = PartitionTargets.of(command, payload);
            return send(new Poll(query, command, payload, deadline, context, state));
        } catch (RuntimeException error) {
            payload.release();
            return CompletableFuture.failedFuture(error);
        }
    }

    CompletableFuture<ByteBuf> sendMessages(ByteBuf payload, ByteBuf query) {
        return sendMessages(payload, query, operationDeadline());
    }

    CompletableFuture<ByteBuf> sendMessages(ByteBuf payload, ByteBuf query, long deadline) {
        return sendMessages(payload, query, deadline, startCall());
    }

    CompletableFuture<ByteBuf> sendMessages(
            ByteBuf payload, ByteBuf query, long deadline, AsyncTcpConnection.TransientFailoverState state) {
        return targetedRequest(
                CommandCode.Messages.SEND.getValue(),
                payload,
                takeBytes(query),
                Optional.empty(),
                deadline,
                state,
                null);
    }

    /**
     * Fetches from the primary of {@code partition} using the encoded stream and topic in {@code topic}.
     * Each target of a fetch carries its own fence, so the request header carries none.
     * Attempts stop {@link DeferredPollOptions#REPLY_MARGIN} before {@code deadline}, preserving the last capacity
     * refusal when no retry fits. In-flight replies keep the full deadline.
     *
     * @param nearby when not null, starts a read on a replica once the fetch holds its deferred slot. Its reply ends
     *     the fetch, a null reply sends the fetch to the primary in the same slot, and a failure ends the fetch.
     */
    CompletableFuture<ByteBuf> fetchRequest(
            ByteBuf payload,
            byte[] topic,
            long partition,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state,
            Supplier<CompletableFuture<ByteBuf>> nearby) {
        return targetedRequest(
                CommandCode.Messages.FETCH_MESSAGES.getValue(),
                payload,
                PartitionTargets.of(topic, partition),
                Optional.of(PartitionContext.EMPTY),
                deadline,
                state,
                nearby);
    }

    private CompletableFuture<ByteBuf> targetedRequest(
            int command,
            ByteBuf payload,
            byte[] target,
            Optional<PartitionContext> context,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state,
            Supplier<CompletableFuture<ByteBuf>> nearby) {
        Poll poll;
        try {
            poll = new Poll(target, command, payload, deadline, context, state);
            poll.nearby = nearby;
        } catch (RuntimeException error) {
            payload.release();
            return CompletableFuture.failedFuture(error);
        }
        return send(poll);
    }

    CompletableFuture<Long> partitionCount(
            StreamId stream, TopicId topic, long deadline, AsyncTcpConnection.TransientFailoverState state) {
        if (state.signedOut()) {
            return CompletableFuture.failedFuture(state.lineageEnded(null));
        }
        ByteBuf query = BytesSerializer.toBytes(stream);
        ByteBuf topicBytes = BytesSerializer.toBytes(topic);
        try {
            query.writeBytes(topicBytes);
            query.writeIntLE(0);
        } finally {
            topicBytes.release();
        }
        byte[] target = takeBytes(query);
        TargetKey topicKey = TargetKey.of(target).topic();
        synchronized (this) {
            Route latest = routes.countSource(topicKey);
            if (latest != null && routeIsCurrent(latest)) {
                return CompletableFuture.completedFuture(latest.partitionsCount);
            }
        }
        return lookup(target, deadline, state, Route::partitionsCount);
    }

    /**
     * The partitions grouped by their primary and split to fit one fetch each, each group in the
     * order of {@code partitions}. A partition without a current route costs a route lookup, and at most {@value
     * #MAX_ROUTE_LOOKUPS_IN_FLIGHT} of them run at once. Once the returned future ends, also by a cancel, no lookup of
     * it runs on. Mirrors readiness_groups in core/sdk/src/driver.rs.
     *
     * @param topic the encoded stream and topic identifiers
     */
    CompletableFuture<List<List<Long>>> readinessGroups(
            byte[] topic, List<Long> partitions, long deadline, AsyncTcpConnection.TransientFailoverState state) {
        return withRoutes(topic, partitions, deadline, state, known -> groupByPrimary(partitions, known));
    }

    /**
     * The context of the current route of each of {@code partitions}, which a fetch stamps on a target whose strategy
     * has none. Routes are looked up as {@link #readinessGroups} looks them up.
     *
     * @param topic the encoded stream and topic identifiers
     */
    CompletableFuture<Map<Long, PartitionContext>> routeContexts(
            byte[] topic, List<Long> partitions, long deadline, AsyncTcpConnection.TransientFailoverState state) {
        return withRoutes(topic, partitions, deadline, state, known -> {
            Map<Long, PartitionContext> contexts = new HashMap<>();
            known.forEach((partition, route) -> contexts.put(partition, route.context));
            return contexts;
        });
    }

    private <T> CompletableFuture<T> withRoutes(
            byte[] topic,
            List<Long> partitions,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state,
            Function<Map<Long, Route>, T> answer) {
        Map<Long, Route> known = new ConcurrentHashMap<>();
        List<Long> unknown = new ArrayList<>();
        synchronized (this) {
            for (long partition : partitions) {
                Route route = routes.get(TargetKey.of(PartitionTargets.of(topic, partition)));
                if (route != null && routeIsCurrent(route)) {
                    known.put(partition, route);
                } else {
                    unknown.add(partition);
                }
            }
        }
        CompletableFuture<T> groups = new CompletableFuture<>();
        Set<CompletableFuture<Route>> lookups = ConcurrentHashMap.newKeySet();
        groups.whenComplete((ignored, error) -> lookups.forEach(lookup -> lookup.cancel(false)));
        CompletableFuture<Void> looked = CompletableFuture.completedFuture(null);
        for (int start = 0; start < unknown.size(); start += MAX_ROUTE_LOOKUPS_IN_FLIGHT) {
            List<Long> batch = unknown.subList(start, Math.min(unknown.size(), start + MAX_ROUTE_LOOKUPS_IN_FLIGHT));
            looked = looked.thenCompose(ignored -> groups.isDone()
                    ? CompletableFuture.completedFuture(null)
                    : CompletableFuture.allOf(batch.stream()
                            .map(partition -> {
                                CompletableFuture<Route> lookup = lookup(
                                        PartitionTargets.of(topic, partition),
                                        deadline,
                                        state.nextHistory(),
                                        Function.identity());
                                lookups.add(lookup);
                                // If the groups ended after the check above, their cancel missed this lookup.
                                if (groups.isDone()) {
                                    lookup.cancel(false);
                                }
                                return lookup.thenAccept(route -> known.put(partition, route));
                            })
                            .toArray(CompletableFuture[]::new)));
        }
        looked.whenComplete((ignored, error) -> {
            if (error != null) {
                groups.completeExceptionally(unwrap(error));
                return;
            }
            if (groups.isDone()) {
                return;
            }
            try {
                groups.complete(answer.apply(known));
            } catch (RuntimeException failure) {
                groups.completeExceptionally(failure);
            }
        });
        return groups;
    }

    /**
     * Marks the routes of {@code partitions} stale after a fetch over them got NOT_PRIMARY, which does not
     * name the partition that moved. Each next lookup asks the last known primary first, and the view of each route
     * stays its floor, so a partition that did not move keeps its route. Mirrors may_have_moved in
     * core/sdk/src/driver/route_cache.rs.
     *
     * @param topic the encoded stream and topic identifiers
     */
    synchronized void mayHaveMoved(byte[] topic, List<Long> partitions) {
        for (long partition : partitions) {
            TargetKey key = TargetKey.of(PartitionTargets.of(topic, partition));
            Route previous = routes.get(key);
            if (previous != null) {
                routes.markStale(key, previous, false, previous.endpoint);
            }
        }
    }

    /**
     * The primary of the cached route of each of {@code partitions}, also of a stale one, or -1 without one. Only
     * hints, read under one monitor.
     *
     * @param topic the encoded stream and topic identifiers
     */
    synchronized int[] cachedPrimaries(byte[] topic, List<Long> partitions) {
        // A lookup key only probes the map, which never keeps it, so one array serves every partition.
        byte[] probe = Arrays.copyOf(topic, topic.length + Integer.BYTES);
        int[] primaries = new int[partitions.size()];
        for (int index = 0; index < primaries.length; index++) {
            PartitionTargets.writePartition(probe, topic.length, partitions.get(index));
            Route route = routes.get(TargetKey.of(probe));
            primaries[index] = route == null ? -1 : route.primaryReplica;
        }
        return primaries;
    }

    /**
     * The primary of the cached route of each partition below {@code count}, or -1 without one, for one that a call
     * would look up again, such as a route that NOT_PRIMARY marked stale or one of an earlier session, or once {@code
     * maxAgeNanos} passed since its lookup and since its primary last answered a request of that partition. A reply
     * for another partition of the same node renews nothing, so a partition that moved is not taken for one that
     * stayed. Read under one monitor.
     *
     * @param topic the encoded stream and topic identifiers
     */
    synchronized int[] confirmedPrimaries(byte[] topic, long count, long maxAgeNanos, long now) {
        // As in cachedPrimaries, one probe array serves every partition.
        byte[] probe = Arrays.copyOf(topic, topic.length + Integer.BYTES);
        int[] primaries = new int[Math.toIntExact(count)];
        for (int partition = 0; partition < primaries.length; partition++) {
            PartitionTargets.writePartition(probe, topic.length, partition);
            Route route = routes.get(TargetKey.of(probe));
            boolean known = route != null && routeIsCurrent(route) && now - route.confirmed.at() <= maxAgeNanos;
            primaries[partition] = known ? route.primaryReplica : -1;
        }
        return primaries;
    }

    private static List<List<Long>> groupByPrimary(List<Long> partitions, Map<Long, Route> routes) {
        Map<ConnectionInfo, List<Long>> byPrimary = new LinkedHashMap<>();
        for (long partition : partitions) {
            byPrimary
                    .computeIfAbsent(routes.get(partition).endpoint, primary -> new ArrayList<>())
                    .add(partition);
        }
        List<List<Long>> groups = new ArrayList<>();
        for (List<Long> group : byPrimary.values()) {
            for (int start = 0; start < group.size(); start += FetchMessages.MAX_PARTITIONS_PER_REQUEST) {
                int end = Math.min(group.size(), start + FetchMessages.MAX_PARTITIONS_PER_REQUEST);
                groups.add(List.copyOf(group.subList(start, end)));
            }
        }
        return List.copyOf(groups);
    }

    private <T> CompletableFuture<T> lookup(
            byte[] target, long deadline, AsyncTcpConnection.TransientFailoverState state, Function<Route, T> answer) {
        Poll lookup = new Poll(
                target,
                CommandCode.Messages.GET_PARTITION_ROUTE.getValue(),
                Unpooled.wrappedBuffer(target),
                deadline,
                Optional.empty(),
                state);
        return AsyncTcpConnection.mapResponse(send(lookup), response -> {
            response.release();
            return answer.apply(lookup.route);
        });
    }

    synchronized void invalidateTopic(StreamId stream, TopicId topic) {
        ByteBuf prefix = BytesSerializer.toBytes(stream);
        ByteBuf topicBytes = BytesSerializer.toBytes(topic);
        try {
            prefix.writeBytes(topicBytes);
            routes.invalidateTopic(TargetKey.of(ByteBufUtil.getBytes(prefix)));
        } finally {
            topicBytes.release();
            prefix.release();
        }
    }

    /**
     * Replays the retained operation once a running replay of it ends. An operation that is no longer retained
     * completes with the outcome that a replay proved for it, without a request.
     */
    CompletableFuture<ByteBuf> resolve(long operationId, Duration timeout) {
        AsyncTcpConnection current = coordinator.get();
        ConsensusSession owner = current.sessionOwner();
        long deadline = System.nanoTime() + timeout.toNanos();
        var resumed = owner.resume(operationId, deadline, current.eventLoop());
        CompletableFuture<ByteBuf> result = new CompletableFuture<>();
        result.whenComplete((response, error) -> {
            if (result.isCancelled()) {
                resumed.cancel(false);
            }
        });
        resumed.whenComplete((ticket, error) -> {
            if (ticket != null) {
                replay(current, ticket, deadline, result);
            } else if (error instanceof IggyOperationException notRetained
                    && notRetained.getErrorCode() == IggyErrorCode.OPERATION_NOT_RETAINED) {
                try {
                    AsyncTcpConnection.completeWithResponse(
                            result, Unpooled.wrappedBuffer(owner.provedOutcome(operationId)), null);
                } catch (RuntimeException proved) {
                    result.completeExceptionally(proved);
                }
            } else {
                result.completeExceptionally(error);
            }
        });
        return result;
    }

    private void replay(
            AsyncTcpConnection current,
            ConsensusSession.Ticket ticket,
            long deadline,
            CompletableFuture<ByteBuf> result) {
        CompletableFuture<ByteBuf> replayed;
        try {
            PartitionContext context = ticket.context();
            var state = new AsyncTcpConnection.TransientFailoverState(context);
            state.restore(ticket);
            ByteBuf frame = ticket.frame();
            ByteBuf payload = frame.slice(
                    frame.readerIndex() + VsrHeaders.HEADER_SIZE, frame.readableBytes() - VsrHeaders.HEADER_SIZE);
            if (ticket.routingBody() == null) {
                replayed = current.send(ticket.commandCode(), payload, deadline, state);
                replayed.whenComplete((response, error) -> {
                    ticket.finishWrite();
                    if (error != null) {
                        state.retainTicket(ticket);
                    }
                });
            } else {
                Poll poll = new Poll(
                        ticket.routingBody(), ticket.commandCode(), payload, deadline, Optional.of(context), state);
                poll.payloadLease = ticket;
                replayed = send(poll);
            }
        } catch (RuntimeException failure) {
            // Gives the claim back, or ends the operation when an abandon or a reset released it before the replay.
            ticket.retain();
            result.completeExceptionally(failure);
            return;
        }
        result.whenComplete((response, error) -> {
            if (result.isCancelled()) {
                replayed.cancel(false);
            }
        });
        replayed.whenComplete((response, error) -> AsyncTcpConnection.completeWithResponse(result, response, error));
    }

    synchronized void clear() {
        routes.clear();
    }

    synchronized boolean hasSeenCluster() {
        return clustered;
    }

    void observeTopology(ClusterMetadata metadata) {
        // Outside the monitor, as in clearSession: a close takes the slot monitor, which a slot holds while it opens
        // its link, and fails the waiters of the dial inline.
        applyTopology(metadata).forEach(Slot::close);
    }

    /** Returns the slots whose endpoints left the roster. */
    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private synchronized List<Slot> applyTopology(ClusterMetadata metadata) {
        rosterSize = metadata.nodes().size();
        clustered |= LeaderAwareness.requiresReplicaAddresses(metadata, replicas.keySet());
        replicas.clear();
        ConnectionInfo leader = null;
        for (var node : metadata.nodes()) {
            if (node.endpoints().tcp() != 0) {
                var endpoint = LeaderAwareness.nodeTarget(metadata, node, clustered ? null : configuredEndpoint);
                replicas.put(node.replicaId(), endpoint);
                if (node.role() == ClusterNodeRole.Leader) {
                    leader = endpoint;
                }
            }
        }
        metadataPrimary = leader;
        if (connectData == null || !coordinator.get().isAuthenticated()) {
            return List.of();
        }
        List<Slot> obsolete = new ArrayList<>();
        connections
                .entrySet()
                .removeIf(entry -> !replicas.containsValue(entry.getKey()) && obsolete.add(entry.getValue()));
        for (ConnectionInfo endpoint : replicas.values()) {
            Slot slot = connections.get(endpoint);
            if (slot == null && connections.size() < MAX_CONNECTIONS) {
                slot = new Slot();
                if (coordinatorEndpoint != null
                        && LeaderAwareness.isSameSpelling(endpoint, coordinatorEndpoint.get())) {
                    slot.connection = coordinator.get();
                    slot.connecting = CompletableFuture.completedFuture(null);
                    Route route = attachmentRoute(endpoint);
                    slot.attachment =
                            new AttachedSession(slot.connection, slot.connection.sessionGeneration(), route.attachment);
                }
                connections.put(endpoint, slot);
                maintain(endpoint, slot, topologyGeneration, 0);
            }
        }
        return obsolete;
    }

    /** The node that the last roster named as metadata primary, or null if it named none. */
    ConnectionInfo metadataPrimary() {
        return metadataPrimary;
    }

    static byte[] takeBytes(ByteBuf payload) {
        try {
            return ByteBufUtil.getBytes(payload);
        } finally {
            payload.release();
        }
    }

    /** Appends the limits that end a deferred poll request. */
    static void writeDeferredOptions(ByteBuf request, DeferredPollOptions options) {
        request.writeLongLE(options.maxWaitMicros())
                .writeIntLE((int) options.minCount())
                .writeIntLE((int) options.maxBytes())
                .writeLongLE(options.requestTimeoutMicros());
    }

    /** The limits that end a deferred poll request or frame, checked by the {@link DeferredPollOptions} constructor. */
    static DeferredPollOptions deferredOptions(ByteBuf request) {
        int parameters = deferredWait(request);
        return new DeferredPollOptions(
                Duration.of(request.getLongLE(parameters), ChronoUnit.MICROS),
                request.getUnsignedIntLE(parameters + DEFERRED_MIN_COUNT_OFFSET),
                deferredMaxBytes(request),
                Duration.of(request.getLongLE(deferredTimeout(request)), ChronoUnit.MICROS));
    }

    /** The index in a deferred poll request or frame of its wait, the first of the limits that end it. */
    static int deferredWait(ByteBuf request) {
        return request.writerIndex() - DEFERRED_PARAMETERS_BYTES;
    }

    /** The index in a deferred poll request or frame of its request timeout. */
    static int deferredTimeout(ByteBuf request) {
        return deferredWait(request) + DEFERRED_TIMEOUT_OFFSET;
    }

    /** The byte limit of a deferred poll request or frame, which also bounds its reply body. */
    static long deferredMaxBytes(ByteBuf request) {
        return request.getUnsignedIntLE(deferredWait(request) + DEFERRED_MAX_BYTES_OFFSET);
    }

    /** The wait and request timeout of a deferred request, checked by the {@link DeferredPollOptions} constructor. */
    static DeferredPollOptions deferredBudget(long waitMicros, long requestTimeoutMicros) {
        return new DeferredPollOptions(
                Duration.of(waitMicros, ChronoUnit.MICROS),
                DeferredPollOptions.DEFAULT_MIN_COUNT,
                DeferredPollOptions.DEFAULT_MAX_BYTES,
                Duration.of(requestTimeoutMicros, ChronoUnit.MICROS));
    }

    /**
     * The index in {@code request} of the wait of a fetch whose body starts at {@code body}. The consumer,
     * stream and topic lead the body, and the request timeout follows the wait.
     */
    static int waitParameters(ByteBuf request, int body) {
        ByteBuf fields = request.duplicate().readerIndex(body);
        fields.skipBytes(Byte.BYTES);
        PartitionTargets.skipIdentifier(fields);
        PartitionTargets.skipIdentifier(fields);
        PartitionTargets.skipIdentifier(fields);
        return fields.readerIndex();
    }

    ConsensusSession sessionOwner() {
        return coordinator.get().sessionOwner();
    }

    AsyncTcpConnection.TransientFailoverState startCall() {
        var state = new AsyncTcpConnection.TransientFailoverState();
        state.startIn(sessionOwner());
        return state;
    }

    /**
     * Passes the outcome of {@code source} to the returned future in a task of the client event loop. The router
     * completes {@code source} under its monitors, and a caller callback there that waits for the client monitor can
     * close a cycle with a sign-in that holds the client monitor and ends the pending polls. The loop is read once
     * here, so a coordinator that is gone when {@code source} completes cannot strand the caller. The loop runs these
     * tasks in order. A cancel of the returned future cancels {@code source}, and it wins over an outcome that has not
     * reached the loop yet. A loop that rejects the task completes the returned future in place, under the monitors of
     * the completing thread. Netty can also drop a task that it accepts during its final shutdown, and then the
     * returned future never completes.
     */
    <T> CompletableFuture<T> onClientLoop(CompletableFuture<T> source) {
        var loop = coordinator.get().eventLoop();
        CompletableFuture<T> caller = new CompletableFuture<>();
        caller.whenComplete((value, error) -> {
            if (caller.isCancelled()) {
                source.cancel(false);
            }
        });
        source.whenComplete((value, error) -> {
            Runnable relay = () -> {
                if (error == null) {
                    caller.complete(value);
                } else {
                    caller.completeExceptionally(error);
                }
            };
            try {
                loop.execute(relay);
            } catch (RejectedExecutionException loopGone) {
                relay.run();
            }
        });
        return caller;
    }

    private CompletableFuture<ByteBuf> send(Poll poll) {
        poll.result.whenComplete((response, error) -> finish(poll, error));
        synchronized (this) {
            if (pending.size() >= MAX_PENDING_POLLS) {
                poll.result.completeExceptionally(
                        new IggyClientException("Too many pending primary polls and offset writes"));
                return poll.result;
            }
            pending.add(poll);
        }
        try {
            poll.state.startIn(coordinator.get().sessionOwner());
            var timeout = coordinator
                    .get()
                    .eventLoop()
                    .schedule(poll::endPending, Math.max(0, poll.deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            poll.result.whenComplete((response, error) -> timeout.cancel(false));
            synchronized (this) {
                if (poll.result.isDone()) {
                    return poll.result;
                }
                if (poll.dataCommand == CommandCode.Messages.POLL_DEFERRED.getValue()
                        || poll.dataCommand == CommandCode.Messages.FETCH_MESSAGES.getValue()) {
                    if (activeDeferredPolls >= MAX_DEFERRED_REQUESTS) {
                        deferredWaiting.add(poll);
                        return poll.result;
                    }
                    poll.deferredAdmitted = true;
                    activeDeferredPolls++;
                }
            }
            begin(poll);
        } catch (RuntimeException error) {
            poll.fail(error);
        }
        return poll.result;
    }

    /**
     * The link to the replica with {@code replicaId}. Without {@code wait}, a link that has not dialed or has no open
     * channel fails with code 58 at once instead of holding the caller until it opens.
     */
    CompletableFuture<AsyncTcpConnection> replicaLink(int replicaId, long deadline, boolean wait) {
        AsyncTcpConnection parent = coordinator.get();
        if (!parent.isAuthenticated()) {
            return parent.awaitAuthentication(deadline, new AsyncTcpConnection.TransientFailoverState())
                    .thenComposeAsync(ignored -> replicaLink(replicaId, deadline, wait), parent.eventLoop());
        }
        ConnectionInfo known = replicaEndpoint(replicaId);
        CompletableFuture<ConnectionInfo> endpoint = known != null
                ? CompletableFuture.completedFuture(known)
                : rosterRefresh.read(parent, deadline).thenApply(ignored -> replicaEndpoint(replicaId));
        return endpoint.thenCompose(target -> {
            if (target == null) {
                return CompletableFuture.failedFuture(
                        IggyServerException.fromTcpResponse(IggyErrorCode.INVALID_IDENTIFIER.getCode(), new byte[0]));
            }
            if (coordinatorEndpoint != null && LeaderAwareness.isSameSpelling(target, coordinatorEndpoint.get())) {
                return wait || parent.hasOpenChannel()
                        ? CompletableFuture.completedFuture(parent)
                        : CompletableFuture.failedFuture(notAccepted());
            }
            boolean open = wait || slotFor(target).isOpen();
            CompletableFuture<AsyncTcpConnection> link = connectionFor(target, deadline);
            return open ? link : CompletableFuture.failedFuture(notAccepted());
        });
    }

    private synchronized ConnectionInfo replicaEndpoint(int replicaId) {
        return replicas.get(replicaId);
    }

    private void finish(Poll poll, Throwable error) {
        poll.finish(error);
        Poll next = null;
        synchronized (this) {
            pending.remove(poll);
            deferredWaiting.remove(poll);
            if (poll.deferredAdmitted) {
                activeDeferredPolls--;
                var waiting = deferredWaiting.iterator();
                while (waiting.hasNext()) {
                    Poll candidate = waiting.next();
                    waiting.remove();
                    if (!candidate.result.isDone()) {
                        candidate.deferredAdmitted = true;
                        activeDeferredPolls++;
                        next = candidate;
                        break;
                    }
                }
            }
        }
        if (next != null) {
            startDeferred(next);
        }
    }

    /** Starts an admitted poll, whose nearby read, if any, goes first and keeps the slot for the primary after it. */
    private void begin(Poll poll) {
        Supplier<CompletableFuture<ByteBuf>> nearby = poll.nearby;
        poll.nearby = null;
        try {
            if (nearby == null) {
                attempt(poll);
                return;
            }
            CompletableFuture<ByteBuf> read = nearby.get();
            poll.activeExchange = read;
            if (poll.result.isDone()) {
                read.cancel(false);
            }
            read.whenComplete((body, error) -> {
                if (error != null) {
                    poll.fail(error);
                } else if (body == null) {
                    begin(poll);
                } else if (!poll.result.complete(body)) {
                    body.release();
                }
            });
        } catch (RuntimeException error) {
            poll.fail(error);
        }
    }

    private void startDeferred(Poll poll) {
        try {
            // Completion can hold another poll's monitor, so admission continues on the client loop.
            coordinator.get().eventLoop().execute(() -> begin(poll));
        } catch (RuntimeException error) {
            List<Poll> waiting;
            synchronized (this) {
                waiting = List.copyOf(deferredWaiting);
                deferredWaiting.clear();
            }
            poll.fail(error);
            waiting.forEach(queued -> queued.fail(error));
        }
    }

    /** Completes once every committing poll and fetch that is pending now has ended, with any outcome. */
    CompletableFuture<Void> committingReadsEnded() {
        List<CompletableFuture<ByteBuf>> committing;
        synchronized (this) {
            committing = pending.stream()
                    .filter(poll -> poll.commits)
                    .map(poll -> poll.result)
                    .toList();
        }
        return CompletableFuture.allOf(committing.stream()
                .map(result -> result.handle((response, error) -> null))
                .toArray(CompletableFuture[]::new));
    }

    CompletableFuture<Void> clearSession() {
        return clearSession(null);
    }

    CompletableFuture<Void> clearSession(AsyncTcpConnection keep) {
        Set<Poll> ending;
        List<Slot> closing;
        synchronized (this) {
            topologyGeneration++;
            clear();
            ending = Set.copyOf(pending);
            deferredWaiting.clear();
            closing = List.copyOf(connections.values());
            connections.clear();
        }
        // A poll timeout holds its own monitor while completion callbacks acquire the router's monitor.
        ending.forEach(Poll::endPending);
        return CompletableFuture.allOf(
                closing.stream().map(slot -> slot.close(keep)).toArray(CompletableFuture[]::new));
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private void attempt(Poll poll) {
        if (poll.result.isDone()) {
            return;
        }
        if (poll.attemptDeadline - System.nanoTime() <= 0) {
            poll.endPending();
            return;
        }
        if (poll.state.signedOut()) {
            poll.fail(poll.state.lineageEnded(null));
            return;
        }
        poll.dataSent = false;
        if (poll.state.ticket() == null && poll.requiresLane) {
            try {
                synchronized (this) {
                    Route known = routes.get(poll.key);
                    if (known != null) {
                        var session = coordinator.get().sessionOwner();
                        boolean inspect = !poll.advancesProgress() && !poll.isMutation();
                        for (ConsensusSession.LaneKey lane : poll.lanesFor(known.context)) {
                            session.checkRetained(lane, poll.isMutation(), inspect);
                        }
                    }
                }
            } catch (RuntimeException error) {
                poll.fail(error);
                return;
            }
        }
        route(poll).thenCompose(route -> enqueue(route, poll)).whenComplete((response, error) -> {
            if (poll.result.isDone()) {
                if (response != null) {
                    response.release();
                }
                return;
            }
            if (error == null) {
                if (poll.route != null) {
                    poll.route.confirmed.renew(System.nanoTime());
                }
                if (!poll.result.complete(response)) {
                    response.release();
                }
                return;
            }
            failedAttempt(poll, error);
        });
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private void failedAttempt(Poll poll, Throwable error) {
        if (poll.retryingRefusal && unwrap(error) instanceof IggyTimeoutException) {
            poll.fail(poll.deadlineRefusal());
            return;
        }
        IggyServerException refusal = AsyncTcpConnection.findServerError(error);
        boolean notPrimary = refusal != null && refusal.getRawErrorCode() == AsyncTcpConnection.NOT_PRIMARY;
        if (notPrimary && poll.dataCommand == CommandCode.Messages.FETCH_MESSAGES.getValue()) {
            // A fetch names several partitions and its refusal does not name the one that moved, so the
            // caller looks up every route of the request again, see mayHaveMoved.
            poll.fail(error);
            return;
        }
        boolean lostLink = connectionFailed(error);
        poll.refreshAfterLoss = lostLink && connectData != null;
        invalidateRoute(poll, error, notPrimary);
        if (!poll.advancesProgress()
                && (lostLink
                        || (refusal != null
                                && refusal.getRawErrorCode() == AsyncTcpConnection.TRANSIENT_NOT_COMMITTED))) {
            if (poll.attemptDeadline - System.nanoTime() <= TimeUnit.MILLISECONDS.toNanos(RETRY_INTERVAL_MILLIS)) {
                // A mutation that an attempt can have applied keeps that in its ticket, which fail() retains.
                poll.fail(lostLink && (poll.isMutation() || !poll.dataSent) ? notAccepted() : uncommitted());
            } else {
                coordinator
                        .get()
                        .eventLoop()
                        .schedule(() -> attempt(poll), RETRY_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
            }
            return;
        }
        if (poll.restartHistory(refusal)) {
            attempt(poll);
            return;
        }
        if (poll.isLifecycleRefusal(refusal)) {
            retryLifecycle(poll, refusal);
            return;
        }
        if (!poll.terminalRoutingRefusal && (isNotAccepted(error) || notPrimary || isCapacityRefusal(refusal))) {
            retry(poll, notPrimary, refusal);
        } else {
            poll.fail(error);
        }
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private synchronized void invalidateRoute(Poll poll, Throwable error, boolean notPrimary) {
        IggyServerException server = AsyncTcpConnection.findServerError(error);
        boolean lostLink = connectionFailed(error);
        if (server != null && server.getRawErrorCode() == IggyErrorCode.HISTORY_UNAVAILABLE.getCode()) {
            routes.invalidateTopic(poll.key.topic());
        } else if (isNotAccepted(error) || notPrimary || lostLink) {
            Route previous = routes.get(poll.key);
            if (previous != null) {
                Route refused = poll.dataSent && poll.route != null ? poll.route : previous;
                ConnectionInfo hint = poll.backupMiss
                        ? metadataPrimary
                        : notPrimary && poll.dataSent
                                ? refused.endpoint
                                : lostLink ? nextReplica(refused.endpoint) : previous.hint;
                routes.markStale(poll.key, refused, notPrimary && poll.dataSent, hint);
            }
        }
    }

    /**
     * The replica after {@code failed} in id order, or null if the roster does not name {@code failed}. A view change
     * passes the primary to the next replica, so it is the likely primary after {@code failed}.
     */
    private synchronized ConnectionInfo nextReplica(ConnectionInfo failed) {
        for (var replica : replicas.entrySet()) {
            if (replica.getValue().equals(failed)) {
                var next = replicas.higherEntry(replica.getKey());
                return (next == null ? replicas.firstEntry() : next).getValue();
            }
        }
        return null;
    }

    private void retryLifecycle(Poll poll, IggyServerException refusal) {
        long delay = poll.lifecycleRetryMillis;
        if (poll.attemptDeadline - System.nanoTime() <= TimeUnit.MILLISECONDS.toNanos(delay)) {
            poll.fail(refusal);
            return;
        }
        poll.lifecycleRefusal = refusal;
        poll.state.renewRequestId();
        poll.lifecycleRetryMillis = Math.min(delay * 2, AsyncTcpConnection.LIFECYCLE_RETRY_MAX_INTERVAL_MS);
        coordinator.get().eventLoop().schedule(() -> attempt(poll), delay, TimeUnit.MILLISECONDS);
    }

    private void retry(Poll poll, boolean notPrimary, IggyServerException refusal) {
        long delay = notPrimary
                ? poll.notPrimarySeen ? poll.notPrimaryRetryMillis : 0
                : TimeUnit.NANOSECONDS.toMillis(
                        poll.state.retryPauseNanos(ThreadLocalRandom.current().nextDouble()));
        if (!poll.retryRefusal(delay, refusal)) {
            return;
        }
        if (notPrimary && poll.notPrimarySeen) {
            poll.notPrimaryRetryMillis = Math.min(delay * 2, MAX_RETRY_INTERVAL_MILLIS);
        }
        poll.notPrimarySeen |= notPrimary;
        coordinator.get().eventLoop().schedule(() -> attempt(poll), delay, TimeUnit.MILLISECONDS);
    }

    private CompletableFuture<Route> route(Poll poll) {
        AsyncTcpConnection parent = coordinator.get();
        if (!parent.isAuthenticated()) {
            return parent.awaitAuthentication(poll.deadline, poll.state)
                    .thenComposeAsync(ignored -> route(poll), parent.eventLoop());
        }
        Route cached;
        synchronized (this) {
            cached = routes.get(poll.key);
            if (!poll.refreshAfterLoss && cached != null && routeIsCurrent(cached)) {
                return CompletableFuture.completedFuture(cached);
            }
        }
        long generation = parent.sessionOwner().generation();
        CompletableFuture<Void> roster = rosterSize == 0 || poll.refreshAfterLoss
                ? rosterRefresh.shared(parent, generation, poll.deadline).whenComplete((ignored, error) -> {
                    poll.terminalRoutingRefusal = error != null && rosterSize == 0;
                })
                : CompletableFuture.completedFuture(null);
        return roster.thenCompose(ignored -> lookupConnection(poll, cached))
                .thenCompose(source -> lookupRoute(source, poll))
                .thenCompose(decoded -> {
                    poll.refreshAfterLoss = false;
                    var known = connectData == null || replicaEndpoint(decoded.primaryReplica()) != null
                            ? CompletableFuture.completedFuture(null)
                            : rosterRefresh.read(parent, poll.deadline);
                    return known.thenApply(ignored -> cacheRoute(parent, poll, decoded, generation));
                });
    }

    private CompletableFuture<PartitionRoute> lookupRoute(AsyncTcpConnection source, Poll poll) {
        poll.lookupSource = source;
        poll.lookupFence = routes.lookupFence();
        boolean byEpoch = (source.protocolVersion() & VsrRequestEncoder.ROUTES_BY_EPOCH) != 0;
        var command =
                byEpoch ? CommandCode.Messages.GET_PARTITION_EPOCH_ROUTE : CommandCode.Messages.GET_PARTITION_ROUTE;
        return confirmNamespaceMiss(
                        source,
                        poll,
                        source.sendRouted(
                                command.getValue(),
                                Unpooled.wrappedBuffer(poll.routingBody),
                                0,
                                poll.deadline,
                                new AsyncTcpConnection.TransientFailoverState()))
                .thenApply(response -> {
                    try {
                        return PartitionRoute.decode(response, byEpoch);
                    } finally {
                        response.release();
                    }
                });
    }

    /**
     * Turns a namespace miss that {@code hop} answered into a non-admission unless {@code hop} is the metadata
     * primary, so the attempt routes again from the metadata primary and the deadline ends the call with code 58. A
     * backup can lack metadata that the metadata primary already committed, and it refused the request before
     * admission.
     */
    private CompletableFuture<ByteBuf> confirmNamespaceMiss(
            AsyncTcpConnection hop, Poll poll, CompletableFuture<ByteBuf> exchange) {
        return exchange.exceptionallyCompose(error -> {
            if (!isNamespaceMiss(error) || poll.state.committed()) {
                return CompletableFuture.failedFuture(error);
            }
            // The miss refused the request before admission, so a deadline during the roster read ends the call as
            // not accepted.
            poll.dataSent = false;
            return isMetadataPrimary(hop, poll.deadline).thenCompose(primary -> {
                if (primary) {
                    return CompletableFuture.failedFuture(error);
                }
                poll.backupMiss = true;
                return CompletableFuture.failedFuture(notAccepted());
            });
        });
    }

    /** Whether {@code error} tells that the replica has no such stream, topic or partition. */
    static boolean isNamespaceMiss(Throwable error) {
        IggyServerException refusal = AsyncTcpConnection.findServerError(error);
        return refusal != null
                && switch (refusal.getErrorCode()) {
                    case STREAM_ID_NOT_FOUND,
                            STREAM_NAME_NOT_FOUND,
                            TOPIC_ID_NOT_FOUND,
                            TOPIC_NAME_NOT_FOUND,
                            PARTITION_NOT_FOUND -> true;
                    default -> false;
                };
    }

    /**
     * Whether {@code hop} reaches the metadata primary, whose namespace miss is final. The belief can predate a view
     * change, so a roster read on {@code hop} must still name its node. No lookup reaches a believed metadata primary
     * without a link, so then the roster on {@code hop} is read to update the belief.
     */
    private CompletableFuture<Boolean> isMetadataPrimary(AsyncTcpConnection hop, long deadline) {
        if (connectData == null) {
            return CompletableFuture.completedFuture(true);
        }
        ConnectionInfo believed = metadataPrimary();
        CompletableFuture<Boolean> matches =
                believed != null && hasLink(believed) ? isNode(hop, believed) : CompletableFuture.completedFuture(true);
        return matches.thenCompose(sameNode -> {
            if (!sameNode) {
                return CompletableFuture.completedFuture(false);
            }
            return rosterRefresh
                    .read(hop, deadline)
                    .handle((ignored, error) -> error == null ? metadataPrimary() : null)
                    .thenCompose(
                            named -> named == null ? CompletableFuture.completedFuture(false) : isNode(hop, named));
        });
    }

    /** Whether the slot of {@code endpoint} holds a connection that is bound and has an open channel. */
    private synchronized boolean hasLink(ConnectionInfo endpoint) {
        Slot slot = connections.get(endpoint);
        AsyncTcpConnection link = slot == null ? null : slot.connection;
        return link != null && slot.attachment != null && link.hasOpenChannel();
    }

    /**
     * Whether {@code hop} is a connection to the roster node at {@code endpoint}. The client can name the node of its
     * own connection with another spelling than the roster, such as a hostname for an address.
     */
    private CompletableFuture<Boolean> isNode(AsyncTcpConnection hop, ConnectionInfo endpoint) {
        Slot slot;
        synchronized (this) {
            slot = connections.get(endpoint);
        }
        if (slot != null && slot.connection == hop) {
            return CompletableFuture.completedFuture(true);
        }
        if (hop != coordinator.get() || coordinatorEndpoint == null) {
            return CompletableFuture.completedFuture(false);
        }
        ConnectionInfo reached = LeaderAwareness.reachedNode(hop, coordinatorEndpoint.get());
        if (reached.port() != endpoint.port()) {
            return CompletableFuture.completedFuture(false);
        }
        if (LeaderAwareness.isSameSpelling(reached, endpoint)) {
            return CompletableFuture.completedFuture(true);
        }
        // Address comparison can resolve a hostname. A slow resolver must not block socket reads or deadlines.
        return CompletableFuture.supplyAsync(() -> LeaderAwareness.isSameAddress(reached, endpoint));
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private CompletableFuture<AsyncTcpConnection> lookupConnection(Poll poll, Route stale) {
        if (poll.result.isDone() || poll.deadline - System.nanoTime() <= 0) {
            return CompletableFuture.failedFuture(notAccepted());
        }
        AsyncTcpConnection current = coordinator.get();
        if (connectData == null || coordinatorEndpoint == null) {
            return CompletableFuture.completedFuture(current);
        }
        // A refusal hints at the primary that can confirm it. A backup miss goes to the metadata
        // leader. Otherwise reuse the coordinator's open channel before trying the other replicas.
        ConnectionInfo target = null;
        synchronized (this) {
            if (stale != null
                    && stale.hint != null
                    && stale.generation == current.sessionOwner().generation()
                    && replicas.containsValue(stale.hint)
                    && !poll.lookupVisited.contains(stale.hint)) {
                target = stale.hint;
            } else if (poll.backupMiss && metadataPrimary != null && !poll.lookupVisited.contains(metadataPrimary)) {
                target = metadataPrimary;
            } else if (!poll.lookupVisited.contains(coordinatorEndpoint.get())) {
                target = coordinatorEndpoint.get();
            } else {
                for (ConnectionInfo candidate : replicas.values()) {
                    if (!poll.lookupVisited.contains(candidate)) {
                        target = candidate;
                        break;
                    }
                }
            }
            if (target == null) {
                poll.lookupVisited.clear();
                return CompletableFuture.failedFuture(notAccepted());
            }
            poll.lookupVisited.add(target);
        }
        if (LeaderAwareness.isSameSpelling(target, coordinatorEndpoint.get())) {
            return CompletableFuture.completedFuture(current);
        }
        return connectionFor(target, poll.deadline).exceptionallyCompose(error -> lookupConnection(poll, stale));
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private synchronized Route cacheRoute(
            AsyncTcpConnection parent, Poll poll, PartitionRoute decoded, long generation) {
        ConnectionInfo endpoint = replicas.get(decoded.primaryReplica());
        if (decoded.partitionsCount() == 0) {
            throw new IggyMalformedResponseException("Partition route contains no partitions");
        }
        if (rosterSize == 0 || (endpoint == null && connectData != null)) {
            poll.terminalRoutingRefusal = true;
            throw notAccepted();
        }
        if (generation != parent.sessionOwner().generation()) {
            poll.lookupVisited.clear();
            throw notAccepted();
        }
        if (Long.compareUnsigned(decoded.metadataOp().longValue(), parent.metadataWatermark()) < 0) {
            throw notAccepted();
        }
        long[] identity = parent.sessionIdentity();
        Attachment attachment = new Attachment(
                identity[0], identity[1], identity[2], decoded.metadataOp().longValue());
        byte[] secret = parent.bindSecret(identity[0], identity[1], identity[2]);
        Route route = new Route(
                endpoint,
                attachment,
                parent,
                generation,
                secret,
                decoded.context(),
                decoded.partitionsCount(),
                !clustered || connectData == null,
                decoded.primaryReplica(),
                decoded.configurationEpoch(),
                decoded.view(),
                decoded.view(),
                0,
                false,
                null,
                new RouteConfirmation(System.nanoTime()));
        if (parent.sessionOwner() != coordinator.get().sessionOwner()
                || parent.sessionOwner().generation() != generation) {
            throw notAccepted();
        }
        Slot slot = connections.get(endpoint);
        boolean direct =
                route.local ? poll.lookupSource == parent : slot != null && slot.connection == poll.lookupSource;
        routes.put(poll.key, route, poll.lookupFence, direct);
        poll.lookupVisited.clear();
        return route;
    }

    private synchronized boolean routeIsCurrent(Route route) {
        AsyncTcpConnection parent = coordinator.get();
        return !route.stale
                && (connectData == null
                        || route.primaryReplica < 0
                        || (clustered != route.local
                                && Objects.equals(route.endpoint, replicas.get(route.primaryReplica))))
                && route.parent.sessionOwner() == parent.sessionOwner()
                && route.generation == parent.sessionOwner().generation()
                && Long.compareUnsigned(route.attachment.watermark, parent.metadataWatermark()) >= 0;
    }

    private CompletableFuture<ByteBuf> enqueue(Route route, Poll poll) {
        if (poll.result.isDone()) {
            return CompletableFuture.failedFuture(notAccepted());
        }
        poll.route = route;
        poll.backupMiss = false;
        if (poll.dataCommand == CommandCode.Messages.GET_PARTITION_ROUTE.getValue()) {
            return CompletableFuture.completedFuture(Unpooled.EMPTY_BUFFER);
        }
        poll.routed();
        poll.context.updateAndGet(caller -> RoutedContext.of(poll.dataCommand, caller, route.context));
        poll.state.setContext(poll.context.get());
        poll.state.setRoutingBody(poll.routingBody);
        if (poll.requiresLane) {
            poll.state.setLanes(poll.lanesFor(route.context));
        }
        if (route.local) {
            poll.dataSent = true;
            CompletableFuture<ByteBuf> exchange = route.parent.sendRouted(
                    poll.dataCommand, poll.payload.retainedDuplicate(), 0, poll.deadline, poll.state);
            poll.activeExchange = exchange;
            if (poll.result.isDone()) {
                exchange.cancel(false);
            }
            return confirmNamespaceMiss(route.parent, poll, exchange);
        }
        return slotFor(route.endpoint).poll(route, poll);
    }

    private synchronized Slot slotFor(ConnectionInfo endpoint) {
        Slot slot = connections.get(endpoint);
        if (slot == null) {
            if (connections.size() >= MAX_CONNECTIONS) {
                throw notAccepted();
            }
            slot = new Slot();
            connections.put(endpoint, slot);
        }
        return slot;
    }

    static Throwable unwrap(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null ? unwrap(error.getCause()) : error;
    }

    static boolean isNotAccepted(Throwable error) {
        return unwrap(error) instanceof IggyServerException server
                && server.getRawErrorCode() == AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED;
    }

    static boolean connectionFailed(Throwable error) {
        if (error instanceof AsyncTcpConnection.LinkFailure) {
            return true;
        }
        if (error instanceof CompletionException && error.getCause() != null) {
            return connectionFailed(error.getCause());
        }
        return error instanceof IggyConnectionException
                || error instanceof IggyNotConnectedException
                || error instanceof IggyTimeoutException
                || error instanceof IOException;
    }

    /**
     * Whether the primary refused for lack of room, deferred poll capacity or the free-space reserve of its data disk.
     * It committed nothing and is still the primary, so the route stays and the same primary is asked again.
     */
    private static boolean isCapacityRefusal(IggyServerException refusal) {
        return refusal != null
                && (refusal.getErrorCode() == IggyErrorCode.DEFERRED_POLL_CAPACITY_EXCEEDED
                        || refusal.getErrorCode() == IggyErrorCode.FREE_SPACE_RESERVE_REACHED);
    }

    static IggyServerException notAccepted() {
        return IggyServerException.fromTcpResponse(AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED, new byte[0]);
    }

    private static IggyServerException uncommitted() {
        return IggyServerException.fromTcpResponse(AsyncTcpConnection.TRANSIENT_NOT_COMMITTED, new byte[0]);
    }

    private final class Slot {
        private volatile AsyncTcpConnection connection;
        private volatile AttachedSession attachment;
        private CompletableFuture<Void> connecting;
        private CompletableFuture<Void> binding;
        private io.netty.util.concurrent.ScheduledFuture<?> maintenance;

        CompletableFuture<ByteBuf> poll(Route route, Poll poll) {
            return prepare(route, poll.deadline).thenCompose(ignored -> sendPoll(route, poll));
        }

        /** Whether the link has dialed and has an open channel, so a request on it waits for no dial. */
        synchronized boolean isOpen() {
            return connecting != null && connecting.isDone() && connection.hasOpenChannel();
        }

        private CompletableFuture<ByteBuf> sendPoll(Route route, Poll poll) {
            if (poll.result.isDone() || !routeIsCurrent(route)) {
                return CompletableFuture.failedFuture(notAccepted());
            }
            AsyncTcpConnection data;
            AttachedSession attached;
            synchronized (this) {
                data = connection;
                attached = attachment;
            }
            if (data == null || attached == null) {
                return CompletableFuture.failedFuture(notAccepted());
            }
            if (!attached.covers(data, route.attachment.withWatermark(route.parent.metadataWatermark()))) {
                return attach(route, poll.deadline).thenCompose(ignored -> sendPoll(route, poll));
            }
            poll.dataSent = true;
            CompletableFuture<ByteBuf> exchange = data.sendRouted(
                    poll.dataCommand, poll.payload.retainedDuplicate(), attached.generation, poll.deadline, poll.state);
            poll.activeExchange = exchange;
            if (poll.result.isDone()) {
                exchange.cancel(false);
            }
            return confirmNamespaceMiss(data, poll, exchange);
        }

        private CompletableFuture<Void> prepare(Route route, long deadline) {
            CompletableFuture<Void> ready;
            AsyncTcpConnection created = null;
            synchronized (this) {
                if (connection == null) {
                    created = connectData.apply(route.endpoint);
                    created.bindSharedSession(
                            route.parent,
                            route.attachment.clientLow,
                            route.attachment.clientHigh,
                            route.attachment.session,
                            route.bindSecret);
                    connection = created;
                    connecting = new CompletableFuture<>();
                }
                ready = connecting;
            }
            if (created != null) {
                AsyncTcpConnection data = created;
                dial(data, deadline).whenComplete((ignored, error) -> {
                    if (error != null) {
                        synchronized (this) {
                            if (connection == data) {
                                connection = null;
                                connecting = null;
                                attachment = null;
                            }
                        }
                        data.close();
                        ready.completeExceptionally(error);
                    } else if (!ready.complete(null)) {
                        data.close();
                    }
                });
            }
            return beforeDeadline(ready, deadline).thenCompose(ignored -> attach(route, deadline));
        }

        @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
        private CompletableFuture<Void> attach(Route route, long deadline) {
            AsyncTcpConnection data;
            Attachment required = route.attachment.withWatermark(route.parent.metadataWatermark());
            CompletableFuture<Void> gate;
            boolean start;
            if (deadline - System.nanoTime() <= 0 || !routeIsCurrent(route)) {
                return CompletableFuture.failedFuture(notAccepted());
            }
            synchronized (this) {
                data = connection;
                if (data == null) {
                    return CompletableFuture.failedFuture(notAccepted());
                }
                if (attachment != null && attachment.covers(data, required)) {
                    return CompletableFuture.completedFuture(null);
                }
                start = binding == null;
                if (start) {
                    binding = new CompletableFuture<>();
                }
                gate = binding;
            }
            if (!start) {
                return beforeDeadline(gate, deadline)
                        .handle((ignored, error) -> null)
                        .thenCompose(ignored -> attach(route, deadline));
            }
            AsyncTcpConnection.TransientFailoverState bindState = new AsyncTcpConnection.TransientFailoverState();
            data.sendRouted(
                            CommandCode.System.BIND_SESSION.getValue(),
                            required.encode(route.bindSecret),
                            0,
                            deadline,
                            bindState)
                    .whenComplete((response, error) -> {
                        if (response != null) {
                            response.release();
                        }
                        synchronized (this) {
                            if (connection == data && error == null) {
                                attachment = new AttachedSession(data, data.sessionGeneration(), required);
                            }
                            if (binding == gate) {
                                binding = null;
                            }
                        }
                        if (error == null) {
                            gate.complete(null);
                        } else {
                            // The bind decides: an unauthenticated reply ended the session that the attach named,
                            // and a failed link says nothing about the session. Neither does a bind that a sign-in
                            // or a sign-out of the caller ended: its 40 is local, and the server still holds the
                            // session, which that sign-in or sign-out replaces itself.
                            IggyServerException refusal = connectionFailed(error) || bindState.signedOut()
                                    ? null
                                    : AsyncTcpConnection.findServerError(error);
                            if (refusal != null
                                    && refusal.getRawErrorCode() == IggyErrorCode.UNAUTHENTICATED.getCode()) {
                                coordinator
                                        .get()
                                        .resetRefusedSession(
                                                required.clientLow, required.clientHigh, refusal.getRawErrorCode());
                            }
                            gate.completeExceptionally(error);
                        }
                    });
            return gate;
        }

        CompletableFuture<Void> close() {
            return close(null);
        }

        CompletableFuture<Void> close(AsyncTcpConnection keep) {
            AsyncTcpConnection previous;
            CompletableFuture<Void> dialing;
            synchronized (this) {
                if (maintenance != null) {
                    maintenance.cancel(false);
                    maintenance = null;
                }
                previous = connection;
                connection = null;
                attachment = null;
                dialing = connecting;
                connecting = null;
                binding = null;
            }
            // Outside the monitor: the waiters of the dial fail inline, and they take the router, poll and client
            // monitors.
            if (dialing != null) {
                dialing.cancel(false);
            }
            return previous == null || previous == keep ? CompletableFuture.completedFuture(null) : previous.close();
        }
    }

    /** One poll or offset write, routed by the routing command and sent as the data command. */
    private static final class Poll {
        private final TargetKey key;
        private final byte[] routingBody;
        private final int dataCommand;
        private final ByteBuf payload;
        private ConsensusSession.Ticket payloadLease;
        private final CompletableFuture<ByteBuf> result = new CompletableFuture<>();
        private final long deadline;
        private long attemptDeadline;
        private volatile CompletableFuture<ByteBuf> activeExchange;
        private boolean deferredAdmitted;
        private volatile Supplier<CompletableFuture<ByteBuf>> nearby;
        // Fixed within one operation once the first route filled it, see RoutedContext.
        private final AtomicReference<PartitionContext> context;
        private final boolean hasCallerContext;
        // Read once, since the deadline timer can run after the payload was released.
        private final boolean requiresLane;
        private final List<ConsensusSession.LaneKey> fetchLanes;
        // A poll or fetch that commits on the server. Its cancel waits for the reply, which tells whether it stored.
        private final boolean commits;
        private boolean historyRefreshed;
        private boolean retryingRefusal;
        // The last capacity refusal, deferred poll capacity or the free-space reserve of the primary, which the call
        // reports when its deadline ends the retries. A budget too short for another attempt also ends them with 58,
        // which would hide it.
        private IggyServerException capacityRefusal;
        private boolean notPrimarySeen;
        private long notPrimaryRetryMillis = RETRY_INTERVAL_MILLIS;
        private boolean terminalRoutingRefusal;
        private boolean refreshAfterLoss;
        private boolean dataSent;
        // The lookups until a route is used start at the metadata primary, which a backup that missed the namespace
        // lags behind.
        private boolean backupMiss;
        private long lifecycleRetryMillis = RETRY_INTERVAL_MILLIS;
        private IggyServerException lifecycleRefusal;
        private Route route;
        private long lookupFence;
        private AsyncTcpConnection lookupSource;
        private final Set<ConnectionInfo> lookupVisited = new HashSet<>();
        private AsyncTcpConnection.TransientFailoverState state;

        private Poll(
                byte[] routingBody,
                int dataCommand,
                ByteBuf payload,
                long deadline,
                Optional<PartitionContext> callerContext,
                AsyncTcpConnection.TransientFailoverState state) {
            this.key = TargetKey.of(routingBody);
            this.routingBody = routingBody;
            this.dataCommand = dataCommand;
            this.payload = payload;
            this.deadline = deadline;
            this.state = state;
            this.context = new AtomicReference<>(callerContext.orElse(null));
            this.hasCallerContext = callerContext.isPresent();
            int pollEnd = payload.writerIndex()
                    - (dataCommand == CommandCode.Messages.POLL_DEFERRED.getValue() ? DEFERRED_PARAMETERS_BYTES : 0);
            boolean fetch = dataCommand == CommandCode.Messages.FETCH_MESSAGES.getValue();
            // Mirrors FetchMessages.keepsReplyMargin, which also applies to a fetch with zero wait.
            this.attemptDeadline = fetch ? deadline - DeferredPollOptions.REPLY_MARGIN.toNanos() : deadline;
            this.fetchLanes = fetch ? FetchMessages.progressLanes(payload) : List.of();
            this.commits = CommittingRead.commits(dataCommand, payload);
            this.requiresLane = isMutation()
                    || dataCommand == CommandCode.ConsumerOffset.GET.getValue()
                    || !fetchLanes.isEmpty()
                    || ((dataCommand == CommandCode.Messages.POLL.getValue()
                                    || dataCommand == CommandCode.Messages.POLL_DEFERRED.getValue())
                            && (payload.getUnsignedByte(pollEnd - 1) != 0
                                    || payload.getUnsignedByte(pollEnd - POLL_PARAMETERS_BYTES)
                                            == PollingKind.Next.asCode()));
        }

        private boolean isMutation() {
            return VsrOperation.operationForCode(dataCommand) != VsrOperation.NON_REPLICATED;
        }

        private boolean advancesProgress() {
            return requiresLane && !isMutation() && dataCommand != CommandCode.ConsumerOffset.GET.getValue();
        }

        private List<ConsensusSession.LaneKey> lanesFor(PartitionContext fallback) {
            return dataCommand == CommandCode.Messages.FETCH_MESSAGES.getValue()
                    ? fetchLanes
                    : List.of(laneFor(fallback));
        }

        private ConsensusSession.LaneKey laneFor(PartitionContext fallback) {
            PartitionContext captured = context.get();
            long incarnation = captured == null ? 0 : captured.incarnation().longValue();
            ByteBuf query = Unpooled.wrappedBuffer(routingBody);
            try {
                return new ConsensusSession.LaneKey(
                        incarnation == 0 ? fallback.incarnation().longValue() : incarnation,
                        query.getUnsignedIntLE(query.writerIndex() - Integer.BYTES),
                        dataCommand != CommandCode.Messages.SEND.getValue());
            } finally {
                query.release();
            }
        }

        private boolean isLifecycleRefusal(IggyServerException refusal) {
            return dataSent
                    && !state.wasUncertain()
                    && refusal != null
                    && refusal.getRawErrorCode() == IggyErrorCode.LIFECYCLE_BUSY.getCode();
        }

        private boolean restartHistory(IggyServerException refusal) {
            if (dataCommand != CommandCode.Messages.SEND.getValue()
                    || hasCallerContext
                    || historyRefreshed
                    || state.wasUncertain()
                    || refusal == null
                    || refusal.getRawErrorCode() != IggyErrorCode.HISTORY_UNAVAILABLE.getCode()) {
                return false;
            }
            historyRefreshed = true;
            if (state.ticket() != null) {
                state.ticket().complete();
            }
            context.set(null);
            state = state.nextHistory();
            lookupVisited.clear();
            return true;
        }

        private void discardConnection() {
            CompletableFuture<ByteBuf> exchange = activeExchange;
            if (exchange != null) {
                exchange.cancel(false);
            }
        }

        // A refusal leaves nothing in flight on a primary until the next route is known,
        // so the flag must survive the route lookup that follows it.
        private synchronized void routed() {
            retryingRefusal = false;
            lifecycleRefusal = null;
        }

        /**
         * Whether a refused attempt gets a retry after {@code delayMillis}. A retry of a deferred poll leaves
         * {@link DeferredPollOptions#REPLY_MARGIN} for the reply, as each attempt of a fetch does, and the resend after
         * a first NOT_PRIMARY is a retry too. So a poll with that margin or less of its budget left gets no retry, also
         * a poll without a wait whose whole budget is that short. It ends with {@link #deadlineRefusal()}.
         */
        private synchronized boolean retryRefusal(long delayMillis, IggyServerException refusal) {
            retryingRefusal = true;
            if (dataCommand == CommandCode.Messages.POLL_DEFERRED.getValue()) {
                attemptDeadline = deadline - DeferredPollOptions.REPLY_MARGIN.toNanos();
            }
            // A later refusal of another kind supersedes it, so the call reports the last one.
            capacityRefusal = isCapacityRefusal(refusal) ? refusal : null;
            if (attemptDeadline - System.nanoTime() <= TimeUnit.MILLISECONDS.toNanos(delayMillis)) {
                fail(deadlineRefusal());
                return false;
            }
            return !result.isDone();
        }

        private void finish(Throwable error) {
            if (error != null) {
                discardConnection();
            }
            payload.release();
            if (payloadLease != null) {
                payloadLease.finishWrite();
            }
            CompletableFuture<Void> settled =
                    state.ticket() == null ? null : state.ticket().attemptSettled();
            if (commits && result.isCancelled() && settled != null && !settled.isDone()) {
                settled.whenComplete((ignored, attemptError) -> settleTicket(error));
            } else if (state.ticket() != null) {
                settleTicket(error);
            }
        }

        private void settleTicket(Throwable error) {
            if (error != null
                    && !state.committed()
                    && (state.wasUncertain()
                            || unwrap(error) instanceof IggyOperationException operationError
                                    && operationError.getErrorCode() == IggyErrorCode.OPERATION_UNCERTAIN)) {
                state.retainTicket();
            } else {
                state.ticket().complete();
            }
        }

        private void fail(Throwable error) {
            result.completeExceptionally(
                    state.ticket() != null && state.wasUncertain() && !state.committed()
                            ? state.retainTicket()
                            : unwrap(error));
        }

        /** Ends a poll between attempts, preserving uncertainty once its frame may have been sent. */
        @SuppressWarnings("checkstyle:CyclomaticComplexity")
        private synchronized void endPending() {
            // Admission supplies the ticket before a lane-bound request can be written.
            boolean mayBeWritten = dataSent && (!requiresLane || state.ticket() != null);
            fail(
                    state.ticket() != null && dataSent && !retryingRefusal && lifecycleRefusal == null
                            ? state.retainTicket()
                            : state.signedOut()
                                    ? state.lineageEnded(null)
                                    : lifecycleRefusal != null
                                            ? lifecycleRefusal
                                            : retryingRefusal
                                                    ? deadlineRefusal()
                                                    : !mayBeWritten ? notAccepted() : uncommitted());
        }

        private synchronized IggyServerException deadlineRefusal() {
            return capacityRefusal != null ? capacityRefusal : notAccepted();
        }
    }

    private record AttachedSession(AsyncTcpConnection connection, long generation, Attachment attachment) {
        boolean covers(AsyncTcpConnection data, Attachment required) {
            return connection == data && generation == data.sessionGeneration() && attachment.covers(required);
        }
    }

    record Route(
            ConnectionInfo endpoint,
            Attachment attachment,
            AsyncTcpConnection parent,
            long generation,
            byte[] bindSecret,
            PartitionContext context,
            long partitionsCount,
            boolean local,
            int primaryReplica,
            BigInteger epoch,
            long view,
            long minimumView,
            long refusedAt,
            boolean stale,
            ConnectionInfo hint,
            RouteConfirmation confirmed) {
        int comparePosition(Route other) {
            int order = epoch.compareTo(other.epoch);
            return order != 0 ? order : Long.compare(view, other.view);
        }

        /**
         * This route, to be looked up again before its next use. The lookup asks {@code lookupHint} first, and an answer
         * of the same incarnation with a view below {@code floorView} does not replace the route.
         */
        Route markedStale(long floorView, long refusal, ConnectionInfo lookupHint) {
            return new Route(
                    endpoint,
                    attachment,
                    parent,
                    generation,
                    bindSecret,
                    context,
                    partitionsCount,
                    local,
                    primaryReplica,
                    epoch,
                    view,
                    floorView,
                    refusal,
                    true,
                    lookupHint,
                    confirmed);
        }
    }

    private record Attachment(long clientLow, long clientHigh, long session, long watermark) {
        private Attachment {
            if ((clientLow == 0 && clientHigh == 0) || session == 0) {
                throw new IggyClientException("Invalid primary poll session identity");
            }
        }

        boolean covers(Attachment required) {
            return clientLow == required.clientLow && clientHigh == required.clientHigh && session == required.session;
        }

        Attachment withWatermark(long floor) {
            return Long.compareUnsigned(watermark, floor) >= 0
                    ? this
                    : new Attachment(clientLow, clientHigh, session, floor);
        }

        ByteBuf encode(byte[] bindSecret) {
            return VsrRequestEncoder.bindSession(
                    UnpooledByteBufAllocator.DEFAULT, clientLow, clientHigh, session, watermark, bindSecret);
        }
    }
}
