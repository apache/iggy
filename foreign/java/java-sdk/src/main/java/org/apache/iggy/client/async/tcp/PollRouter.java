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
import io.netty.util.concurrent.ScheduledFuture;
import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.client.async.tcp.vsr.VsrHeaders;
import org.apache.iggy.client.async.tcp.vsr.VsrRequestEncoder;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.cluster.ClusterNodeRole;
import org.apache.iggy.cluster.ClusterNodeStatus;
import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.exception.IggyNotConnectedException;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyTimeoutException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.partition.PartitionRoute;
import org.apache.iggy.serde.BytesSerializer;
import org.apache.iggy.serde.CommandCode;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.apache.iggy.client.async.tcp.PollPayloads.connectionFailed;
import static org.apache.iggy.client.async.tcp.PollPayloads.isCapacityRefusal;
import static org.apache.iggy.client.async.tcp.PollPayloads.isNotAccepted;
import static org.apache.iggy.client.async.tcp.PollPayloads.unwrap;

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

    private static final int MAX_CONNECTIONS = 256;
    private static final int MAX_PENDING_POLLS = 4096;
    private static final long MAX_RETRY_INTERVAL_MILLIS = 1000;
    private static final long MAX_REDIAL_MILLIS = 2000;

    private final Supplier<AsyncTcpConnection> coordinator;
    private final Function<ConnectionInfo, AsyncTcpConnection> connectData;
    private final Duration pollTimeout;
    private final PartitionRoutes routes = new PartitionRoutes();
    private final RouteWatch routeWatch = new RouteWatch();
    private Supplier<ConnectionInfo> coordinatorEndpoint;
    private ConnectionInfo configuredEndpoint;
    private int activeDials;
    private long topologyGeneration;
    private final Map<ConnectionInfo, Slot> connections = new HashMap<>();
    private final Set<RoutedPoll> pending = new HashSet<>();
    private final Set<RoutedPoll> deferredWaiting = new LinkedHashSet<>();
    private int activeDeferredPolls;
    private volatile RouterState routerState = RouterState.OPEN;
    private volatile int rosterSize;
    private boolean clustered;
    private final RosterRefresh rosterRefresh = new RosterRefresh(this::observeTopology);
    private final NavigableMap<Integer, ConnectionInfo> replicas = new TreeMap<>();
    private final Set<ConnectionInfo> healthyReplicas = new HashSet<>();
    private final Map<RouteLookupKey, CompletableFuture<Route>> routeLookups = new HashMap<>();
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

    void configureRouteWatch(Duration idleMax, Duration progressInterval, LongSupplier nanoClock) {
        routeWatch.configure(idleMax, progressInterval, nanoClock);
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
                routeWatch.nowNanos(),
                new RouteConfirmation(System.nanoTime()));
    }

    private void maintain(ConnectionInfo endpoint, Slot slot, long generation, long delay) {
        synchronized (this) {
            if (isStopped() || generation != topologyGeneration || connections.get(endpoint) != slot) {
                return;
            }
            slot.maintenance = coordinator
                    .get()
                    .eventLoop()
                    .schedule(
                            () -> {
                                synchronized (PollRouter.this) {
                                    if (isStopped()
                                            || generation != topologyGeneration
                                            || connections.get(endpoint) != slot) {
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

    private <T> CompletableFuture<T> beforeDeadline(CompletableFuture<T> source, long deadline) {
        if (source.isDone()) {
            return source;
        }
        CompletableFuture<T> result = new CompletableFuture<>();
        var timer = coordinator
                .get()
                .eventLoop()
                .schedule(
                        () -> result.completeExceptionally(notAccepted()),
                        Math.max(0, deadline - System.nanoTime()),
                        TimeUnit.NANOSECONDS);
        source.whenComplete((value, error) -> {
            if (error == null) {
                result.complete(value);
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
            byte[] query = PollPayloads.partitionQuery(command, payload);
            return send(new RoutedPoll(query, command, payload, deadline, context, state));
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
                PollPayloads.takeBytes(query),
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
                PollPayloads.target(topic, partition),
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
        RoutedPoll poll;
        try {
            poll = new RoutedPoll(target, command, payload, deadline, context, state);
            poll.nearby = nearby;
        } catch (RuntimeException error) {
            payload.release();
            return CompletableFuture.failedFuture(error);
        }
        return send(poll);
    }

    /** Sends a non-replicated request to the replica with {@code replicaId}, see {@link ReplicaRequests#send}. */
    CompletableFuture<ByteBuf> replicaRequest(int replicaId, int code, byte[] payload) {
        return ReplicaRequests.send(this, coordinator, replicaId, code, payload, operationDeadline());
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
        byte[] target = PollPayloads.takeBytes(query);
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
     * it runs on. A client in a rack groups by primary only to size and place fetches that read in its rack where they
     * can, so an idle route serves, see {@link #routeIsCurrentForReplica}. Mirrors readiness_groups in
     * core/sdk/src/driver.rs.
     *
     * @param topic the encoded stream and topic identifiers
     */
    CompletableFuture<List<List<Long>>> readinessGroups(
            byte[] topic, List<Long> partitions, long deadline, AsyncTcpConnection.TransientFailoverState state) {
        boolean inRack = racks.hasRack();
        return withRoutes(
                topic, partitions, deadline, state, inRack, known -> PollPayloads.groupByPrimary(partitions, known));
    }

    /**
     * Applies {@code answer} to the route of each of {@code partitions}, looked up as {@link #readinessGroups} looks
     * them up. With {@code acceptIdle}, a cached route that only went idle serves, see {@link #routeIsCurrentForReplica}.
     *
     * @param topic the encoded stream and topic identifiers
     */
    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    <T> CompletableFuture<T> withRoutes(
            byte[] topic,
            List<Long> partitions,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state,
            boolean acceptIdle,
            Function<Map<Long, Route>, T> answer) {
        Map<Long, Route> known = new ConcurrentHashMap<>();
        List<Long> unknown = new ArrayList<>();
        synchronized (this) {
            for (long partition : partitions) {
                Route route = routes.get(TargetKey.of(PollPayloads.target(topic, partition)));
                if (route != null && (acceptIdle ? routeIsCurrentForReplica(route) : routeIsCurrent(route))) {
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
                                        PollPayloads.target(topic, partition),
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
            TargetKey key = TargetKey.of(PollPayloads.target(topic, partition));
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
        return routes.primaries(topic, partitions.size(), partitions::get, route -> true);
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
        return routes.primaries(
                topic,
                Math.toIntExact(count),
                partition -> partition,
                route -> routeIsCurrent(route) && now - route.confirmed.at() <= maxAgeNanos);
    }

    private <T> CompletableFuture<T> lookup(
            byte[] target, long deadline, AsyncTcpConnection.TransientFailoverState state, Function<Route, T> answer) {
        RoutedPoll lookup = new RoutedPoll(
                target,
                CommandCode.Messages.GET_PARTITION_ROUTE.getValue(),
                Unpooled.wrappedBuffer(target),
                deadline,
                Optional.empty(),
                state);
        return TcpConnectionSupport.mapResponse(send(lookup), response -> {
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
                    TcpConnectionSupport.completeWithResponse(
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
                RoutedPoll poll = new RoutedPoll(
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
        replayed.whenComplete((response, error) -> TcpConnectionSupport.completeWithResponse(result, response, error));
    }

    synchronized void clear() {
        routes.clear();
        routeLookups.clear();
        routeWatch.clearReplies();
    }

    synchronized boolean hasSeenCluster() {
        return clustered;
    }

    void observeTopology(ClusterMetadata metadata) {
        // Outside the monitor, as in clearSession: a close takes the slot monitor, which a slot holds while it opens
        // its link, and fails the waiters of the dial inline. Read coordinator after the slots left the map so a
        // concurrent publishConnection cannot see ownsConnection(old) == true while this keeps the new coordinator.
        List<Slot> obsolete = applyTopology(metadata);
        AsyncTcpConnection keep = coordinator.get();
        obsolete.forEach(slot -> slot.close(keep));
    }

    /** Returns the slots whose endpoints left the roster. */
    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private synchronized List<Slot> applyTopology(ClusterMetadata metadata) {
        rosterSize = metadata.nodes().size();
        clustered |= LeaderAwareness.requiresReplicaAddresses(metadata, replicas.keySet());
        replicas.clear();
        healthyReplicas.clear();
        ConnectionInfo leader = null;
        for (var node : metadata.nodes()) {
            if (node.endpoints().tcp() != 0) {
                var endpoint = LeaderAwareness.nodeTarget(metadata, node, clustered ? null : configuredEndpoint);
                replicas.put(node.replicaId(), endpoint);
                if (node.status() == ClusterNodeStatus.Healthy) {
                    healthyReplicas.add(endpoint);
                }
                if (node.role() == ClusterNodeRole.Leader
                        && (node.status() == ClusterNodeStatus.Healthy
                                || node.status() == ClusterNodeStatus.Maintenance)) {
                    leader = endpoint;
                }
            }
        }
        metadataPrimary = leader;
        if (isStopped() || connectData == null || !coordinator.get().isAuthenticated()) {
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

    synchronized void reopen() {
        routerState = RouterState.OPEN;
    }

    synchronized void markClosed() {
        routerState = RouterState.CLOSED;
    }

    synchronized void markDisconnected() {
        routerState = RouterState.DISCONNECTED;
    }

    boolean isStopped() {
        return routerState == RouterState.CLOSED || routerState == RouterState.DISCONNECTED;
    }

    IggyNotConnectedException stoppedError() {
        return new IggyNotConnectedException(
                routerState == RouterState.CLOSED ? "Client is closed" : "Client is disconnected");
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

    private CompletableFuture<ByteBuf> send(RoutedPoll poll) {
        poll.result.whenComplete((response, error) -> finish(poll, error));
        synchronized (this) {
            if (isStopped()) {
                poll.result.completeExceptionally(stoppedError());
                return poll.result;
            }
            if (routerState == RouterState.CLOSING && poll.commits) {
                poll.result.completeExceptionally(notAccepted());
                return poll.result;
            }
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
            var authState = new AsyncTcpConnection.TransientFailoverState();
            authState.startIn(parent.sessionOwner());
            return parent.awaitAuthentication(deadline, authState)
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

    private void finish(RoutedPoll poll, Throwable error) {
        poll.finish(error);
        if (poll.commits && !poll.settled.isDone()) {
            poll.settled.thenRun(() -> removePending(poll));
        } else {
            removePending(poll);
        }
    }

    private void removePending(RoutedPoll poll) {
        RoutedPoll next = null;
        synchronized (this) {
            pending.remove(poll);
            deferredWaiting.remove(poll);
            if (poll.deferredAdmitted) {
                activeDeferredPolls--;
                var waiting = deferredWaiting.iterator();
                while (waiting.hasNext()) {
                    RoutedPoll candidate = waiting.next();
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
    private void begin(RoutedPoll poll) {
        try {
            if (!poll.startNearby(() -> begin(poll))) {
                attempt(poll);
            }
        } catch (RuntimeException error) {
            poll.fail(error);
        }
    }

    private void startDeferred(RoutedPoll poll) {
        try {
            // Completion can hold another poll's monitor, so admission continues on the client loop.
            coordinator.get().eventLoop().execute(() -> begin(poll));
        } catch (RuntimeException error) {
            List<RoutedPoll> waiting;
            synchronized (this) {
                waiting = List.copyOf(deferredWaiting);
                deferredWaiting.clear();
            }
            poll.fail(error);
            waiting.forEach(queued -> queued.fail(error));
        }
    }

    /**
     * Marks the router closing to refuse new committing reads, and completes once every committing poll and fetch
     * that is pending now has settled, with any outcome.
     */
    CompletableFuture<Void> committingReadsEnded() {
        List<CompletableFuture<Void>> committing;
        synchronized (this) {
            if (routerState == RouterState.OPEN) {
                routerState = RouterState.CLOSING;
            }
            committing = pending.stream()
                    .filter(poll -> poll.commits)
                    .map(poll -> poll.settled)
                    .toList();
        }
        return CompletableFuture.allOf(committing.toArray(CompletableFuture[]::new));
    }

    CompletableFuture<Void> clearSession() {
        return clearSession(null);
    }

    CompletableFuture<Void> clearSession(AsyncTcpConnection keep) {
        Set<RoutedPoll> ending;
        List<Slot> closing;
        synchronized (this) {
            topologyGeneration++;
            clear();
            routeWatch.stop();
            ending = Set.copyOf(pending);
            deferredWaiting.clear();
            closing = List.copyOf(connections.values());
            connections.clear();
        }
        // A poll timeout holds its own monitor while completion callbacks acquire the router's monitor.
        ending.forEach(RoutedPoll::endPending);
        return CompletableFuture.allOf(
                closing.stream().map(slot -> slot.close(keep)).toArray(CompletableFuture[]::new));
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private void attempt(RoutedPoll poll) {
        if (poll.result.isDone()) {
            return;
        }
        if (isStopped()) {
            poll.fail(stoppedError());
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
                if (poll.dataSent && poll.route != null) {
                    routeWatch.noteReply(poll.route.endpoint);
                    poll.route.confirmed.renew(System.nanoTime());
                }
                if (!poll.result.complete(response)) {
                    response.release();
                }
                return;
            }
            if (poll.consumeMovedExchange()) {
                retryAfterRouteMove(poll);
                return;
            }
            failedAttempt(poll, error);
        });
    }

    private void retryAfterRouteMove(RoutedPoll poll) {
        CompletableFuture<Void> settled = poll.state.exchangeSettled();
        Runnable retry = () -> {
            if (poll.result.isDone()) {
                return;
            }
            try {
                coordinator.get().eventLoop().execute(() -> attempt(poll));
            } catch (RejectedExecutionException loopGone) {
                poll.fail(notAccepted());
            }
        };
        if (settled != null && !settled.isDone()) {
            settled.whenComplete((ignored, error) -> retry.run());
        } else {
            retry.run();
        }
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private void failedAttempt(RoutedPoll poll, Throwable error) {
        if (poll.retryingRefusal && unwrap(error) instanceof IggyTimeoutException) {
            poll.fail(poll.deadlineRefusal());
            return;
        }
        IggyServerException refusal = TcpConnectionSupport.findServerError(error);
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
            if (isStopped()) {
                poll.fail(stoppedError());
            } else if (poll.attemptDeadline - System.nanoTime()
                    <= TimeUnit.MILLISECONDS.toNanos(RETRY_INTERVAL_MILLIS)) {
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
            if (isStopped()) {
                poll.fail(stoppedError());
            } else {
                retryLifecycle(poll, refusal);
            }
            return;
        }
        if (!poll.terminalRoutingRefusal && (isNotAccepted(error) || notPrimary || isCapacityRefusal(refusal))) {
            if (isStopped()) {
                poll.fail(stoppedError());
            } else {
                retry(poll, notPrimary, refusal);
            }
        } else {
            poll.fail(error);
        }
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private synchronized void invalidateRoute(RoutedPoll poll, Throwable error, boolean notPrimary) {
        IggyServerException server = TcpConnectionSupport.findServerError(error);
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

    private void retryLifecycle(RoutedPoll poll, IggyServerException refusal) {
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

    private void retry(RoutedPoll poll, boolean notPrimary, IggyServerException refusal) {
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

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    private CompletableFuture<Route> route(RoutedPoll poll) {
        AsyncTcpConnection parent = coordinator.get();
        if (!parent.isAuthenticated()) {
            return parent.awaitAuthentication(poll.deadline, poll.state)
                    .thenComposeAsync(ignored -> route(poll), parent.eventLoop());
        }
        long generation = parent.sessionOwner().generation();
        boolean shareable = !poll.refreshAfterLoss
                && !poll.backupMiss
                && poll.refusedIncarnation == null
                && poll.lookupVisited.isEmpty();
        Route cached;
        RouteLookupKey lookupKey = null;
        CompletableFuture<Route> leaderFuture = null;
        synchronized (this) {
            if (isStopped()) {
                return CompletableFuture.failedFuture(stoppedError());
            }
            cached = routes.get(poll.key);
            if (!poll.refreshAfterLoss && cached != null && routeIsCurrent(cached)) {
                return CompletableFuture.completedFuture(cached);
            }
            if (shareable) {
                lookupKey = new RouteLookupKey(poll.key, generation);
                CompletableFuture<Route> inFlight = routeLookups.get(lookupKey);
                if (inFlight != null) {
                    return beforeDeadline(inFlight, poll.deadline).exceptionallyCompose(error -> {
                        if (rosterSize == 0) {
                            poll.terminalRoutingRefusal = true;
                            return CompletableFuture.failedFuture(error);
                        }
                        Throwable cause = unwrap(error);
                        if (cause instanceof IggyTimeoutException || cause instanceof CancellationException) {
                            // A leader-specific timeout or cancel must not look like a lost link to followers,
                            // which would make them unshareable or fail a committing read before its own deadline.
                            return CompletableFuture.failedFuture(notAccepted());
                        }
                        return CompletableFuture.failedFuture(error);
                    });
                }
                leaderFuture = new CompletableFuture<>();
                routeLookups.put(lookupKey, leaderFuture);
            }
        }
        CompletableFuture<Route> lookup = executeRouteLookup(parent, poll, cached, generation);
        if (leaderFuture == null) {
            return lookup;
        }
        RouteLookupKey key = lookupKey;
        CompletableFuture<Route> shared = leaderFuture;
        lookup.whenComplete((resolved, error) -> {
            synchronized (this) {
                routeLookups.remove(key, shared);
            }
            if (error == null) {
                shared.complete(resolved);
            } else {
                shared.completeExceptionally(error);
            }
        });
        return beforeDeadline(shared, poll.deadline);
    }

    private CompletableFuture<Route> executeRouteLookup(
            AsyncTcpConnection parent, RoutedPoll poll, Route cached, long generation) {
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

    private CompletableFuture<PartitionRoute> lookupRoute(AsyncTcpConnection source, RoutedPoll poll) {
        poll.lookupSource = source;
        poll.lookupFence = routes.lookupFence();
        ConnectionInfo believedBefore = metadataPrimary();
        boolean byEpoch = (source.protocolVersion() & VsrRequestEncoder.ROUTES_BY_EPOCH) != 0;
        var command =
                byEpoch ? CommandCode.Messages.GET_PARTITION_EPOCH_ROUTE : CommandCode.Messages.GET_PARTITION_ROUTE;
        return confirmNamespaceMiss(
                        source,
                        believedBefore,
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
     * Turns a namespace miss that {@code hop} answered into a non-admission unless {@code hop} was the metadata
     * primary before the request and still is after a roster read, so a lagging backup that becomes primary after
     * answering is asked again before its miss counts as final.
     */
    private CompletableFuture<ByteBuf> confirmNamespaceMiss(
            AsyncTcpConnection hop,
            ConnectionInfo believedBefore,
            RoutedPoll poll,
            CompletableFuture<ByteBuf> exchange) {
        return exchange.exceptionallyCompose(error -> {
            if (!isNamespaceMiss(error) || poll.state.committed()) {
                return CompletableFuture.failedFuture(error);
            }
            // The miss refused the request before admission, so a deadline during the roster read ends the call as
            // not accepted.
            poll.dataSent = false;
            return isMetadataPrimary(hop, believedBefore, poll.deadline).thenCompose(primary -> {
                if (primary) {
                    return CompletableFuture.failedFuture(error);
                }
                poll.backupMiss = true;
                ConnectionInfo currentPrimary = metadataPrimary();
                if (currentPrimary != null) {
                    synchronized (PollRouter.this) {
                        poll.lookupVisited.remove(currentPrimary);
                    }
                }
                return CompletableFuture.failedFuture(notAccepted());
            });
        });
    }

    /** Whether {@code error} tells that the replica has no such stream, topic or partition. */
    static boolean isNamespaceMiss(Throwable error) {
        IggyServerException refusal = TcpConnectionSupport.findServerError(error);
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
     * Whether {@code hop} was the believed metadata primary before the request and is still named as metadata primary
     * after a roster read on {@code hop}. If the believed primary had no link or was unknown, the roster on {@code hop}
     * is still read to update the belief, while returning false so the newly elected primary is asked once more.
     */
    private CompletableFuture<Boolean> isMetadataPrimary(
            AsyncTcpConnection hop, ConnectionInfo believedBefore, long deadline) {
        if (connectData == null) {
            return CompletableFuture.completedFuture(true);
        }
        CompletableFuture<Boolean> wasPrimary =
                believedBefore != null ? isNode(hop, believedBefore) : CompletableFuture.completedFuture(false);
        return wasPrimary.thenCompose(before -> {
            if (!before && believedBefore != null && hasLink(believedBefore)) {
                return CompletableFuture.completedFuture(false);
            }
            return rosterRefresh
                    .read(hop, deadline)
                    .handle((ignored, error) -> error == null ? metadataPrimary() : null)
                    .thenCompose(named ->
                            !before || named == null ? CompletableFuture.completedFuture(false) : isNode(hop, named));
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
    private CompletableFuture<AsyncTcpConnection> lookupConnection(RoutedPoll poll, Route stale) {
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
            AsyncTcpConnection parent, RoutedPoll poll, PartitionRoute decoded, long generation) {
        Route route = installRoute(
                parent,
                poll.key,
                poll.lookupSource,
                poll.lookupFence,
                poll.refusedIncarnation,
                decoded,
                generation,
                poll);
        poll.lookupVisited.clear();
        return route;
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity", "checkstyle:ParameterNumber"})
    private synchronized Route installRoute(
            AsyncTcpConnection parent,
            TargetKey key,
            AsyncTcpConnection source,
            long lookupFence,
            BigInteger refusedIncarnation,
            PartitionRoute decoded,
            long generation,
            RoutedPoll poll) {
        ConnectionInfo endpoint = replicas.get(decoded.primaryReplica());
        if (decoded.partitionsCount() == 0) {
            throw new IggyMalformedResponseException("Partition route contains no partitions");
        }
        if (rosterSize == 0 || (endpoint == null && connectData != null)) {
            if (poll != null) {
                poll.terminalRoutingRefusal = true;
            }
            throw notAccepted();
        }
        if (generation != parent.sessionOwner().generation()) {
            if (poll != null) {
                poll.lookupVisited.clear();
            }
            throw notAccepted();
        }
        if (Long.compareUnsigned(decoded.metadataOp().longValue(), parent.metadataWatermark()) < 0) {
            throw notAccepted();
        }
        if (refusedIncarnation != null
                && refusedIncarnation.equals(decoded.context().incarnation())
                && clustered
                && connectData != null
                && metadataPrimary != null
                && !isMetadataPrimaryLink(parent, source)) {
            if (poll != null) {
                poll.backupMiss = true;
            }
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
                routeWatch.nowNanos(),
                new RouteConfirmation(System.nanoTime()));
        if (parent.sessionOwner() != coordinator.get().sessionOwner()
                || parent.sessionOwner().generation() != generation) {
            throw notAccepted();
        }
        Slot slot = connections.get(endpoint);
        boolean direct = route.local ? source == parent : slot != null && slot.connection == source;
        routes.put(key, route, lookupFence, direct);
        return route;
    }

    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    CompletableFuture<Boolean> probeMovedRoute(RoutedPoll poll, Route sentRoute, CompletableFuture<ByteBuf> exchange) {
        if (poll.result.isDone() || exchange.isDone() || poll.activeExchange != exchange) {
            return CompletableFuture.completedFuture(false);
        }
        List<ConnectionInfo> others;
        synchronized (this) {
            if (isStopped() || replicas.size() <= 1) {
                return CompletableFuture.completedFuture(false);
            }
            others = new ArrayList<>(replicas.size());
            for (ConnectionInfo candidate : replicas.values()) {
                if (!Objects.equals(candidate, sentRoute.endpoint) && healthyReplicas.contains(candidate)) {
                    others.add(candidate);
                }
            }
        }
        if (others.isEmpty()) {
            return CompletableFuture.completedFuture(false);
        }
        AsyncTcpConnection parent = coordinator.get();
        long generation = parent.sessionOwner().generation();
        long fence = routes.lookupFence();
        long answerBy = Math.min(poll.deadline, System.nanoTime() + routeWatch.progressIntervalNanos());
        AtomicBoolean moved = new AtomicBoolean();
        return RouteWatch.probeReplicas(
                others,
                poll,
                sentRoute,
                answerBy,
                target ->
                        coordinatorEndpoint != null && LeaderAwareness.isSameSpelling(target, coordinatorEndpoint.get())
                                ? CompletableFuture.completedFuture(parent)
                                : connectionFor(target, answerBy),
                (source, decoded) -> {
                    if (acceptMovedRoute(parent, poll, source, fence, decoded, generation)
                            && moved.compareAndSet(false, true)) {
                        rerouteWrite(poll, exchange);
                        return true;
                    }
                    return false;
                });
    }

    private boolean acceptMovedRoute(
            AsyncTcpConnection parent,
            RoutedPoll poll,
            AsyncTcpConnection source,
            long fence,
            PartitionRoute decoded,
            long generation) {
        try {
            installRoute(parent, poll.key, source, fence, null, decoded, generation, null);
            return true;
        } catch (RuntimeException rejected) {
            return false;
        }
    }

    private void rerouteWrite(RoutedPoll poll, CompletableFuture<ByteBuf> exchange) {
        synchronized (poll) {
            if (poll.finished || poll.result.isDone() || poll.activeExchange != exchange) {
                return;
            }
            poll.movedExchange = exchange;
        }
        exchange.cancel(false);
    }

    private boolean isMetadataPrimaryLink(AsyncTcpConnection parent, AsyncTcpConnection source) {
        Slot primarySlot = connections.get(metadataPrimary);
        if (primarySlot != null && primarySlot.connection == source) {
            return true;
        }
        return source == parent
                && coordinatorEndpoint != null
                && LeaderAwareness.isSameSpelling(
                        metadataPrimary, LeaderAwareness.reachedNode(parent, coordinatorEndpoint.get()));
    }

    private synchronized boolean routeIsCurrent(Route route) {
        return routeIsCurrentForReplica(route)
                && (!clustered || connectData == null || routeWatch.isFresh(route.endpoint, route.refreshedAtNanos));
    }

    /**
     * {@link #routeIsCurrent} without the idle check of {@link RouteWatch}, for a fetch that reads on a replica in the
     * rack of the client, see {@link RackRouting#readsInRack}, and for the grouping of a client in a rack.
     */
    private synchronized boolean routeIsCurrentForReplica(Route route) {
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

    private CompletableFuture<ByteBuf> enqueue(Route route, RoutedPoll poll) {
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
        poll.state.setRoutingBody(
                poll.routingBody,
                poll.isMutation() && connectData != null && hasMultipleReplicas()
                        ? exchange -> routeWatch.watch(
                                this,
                                poll,
                                route,
                                exchange,
                                () -> coordinator.get().eventLoop())
                        : null);
        if (poll.requiresLane) {
            poll.state.setLanes(poll.lanesFor(route.context));
        }
        if (route.local) {
            return dispatchDataExchange(route.parent, 0, poll);
        }
        return slotFor(route.endpoint).poll(route, poll);
    }

    @SuppressWarnings("checkstyle:CyclomaticComplexity")
    private CompletableFuture<ByteBuf> dispatchDataExchange(
            AsyncTcpConnection link, long sessionGeneration, RoutedPoll poll) {
        ConnectionInfo believedBefore = metadataPrimary();
        ByteBuf copy;
        synchronized (poll) {
            if (poll.finished || poll.result.isDone()) {
                return CompletableFuture.failedFuture(notAccepted());
            }
            poll.dataSent = true;
            poll.dispatching = true;
            copy = poll.payload.retainedDuplicate();
        }
        CompletableFuture<ByteBuf> exchange;
        try {
            exchange = link.sendRouted(poll.dataCommand, copy, sessionGeneration, poll.deadline, poll.state);
        } catch (RuntimeException failure) {
            boolean settleNow;
            Throwable finishError;
            synchronized (poll) {
                poll.dispatching = false;
                settleNow = poll.finished;
                finishError = poll.finishError;
            }
            if (settleNow) {
                poll.settleAfterExchange(finishError);
            }
            throw failure;
        }
        boolean finishNow;
        Throwable finishError;
        synchronized (poll) {
            poll.dispatching = false;
            poll.activeExchange = exchange;
            finishNow = poll.finished;
            finishError = poll.finishError;
        }
        if (finishNow) {
            if (finishError != null) {
                exchange.cancel(false);
            }
            poll.settleAfterExchange(finishError);
        }
        return confirmNamespaceMiss(link, believedBefore, poll, exchange);
    }

    private boolean hasMultipleReplicas() {
        return rosterSize > 1;
    }

    private synchronized Slot slotFor(ConnectionInfo endpoint) {
        if (isStopped()) {
            throw stoppedError();
        }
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

    static IggyServerException notAccepted() {
        return IggyServerException.fromTcpResponse(AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED, new byte[0]);
    }

    static IggyServerException uncommitted() {
        return IggyServerException.fromTcpResponse(AsyncTcpConnection.TRANSIENT_NOT_COMMITTED, new byte[0]);
    }

    private final class Slot {
        private volatile AsyncTcpConnection connection;
        private volatile AttachedSession attachment;
        private CompletableFuture<Void> connecting;
        private CompletableFuture<Void> binding;
        private ScheduledFuture<?> maintenance;
        private boolean closed;

        CompletableFuture<ByteBuf> poll(Route route, RoutedPoll poll) {
            return prepare(route, poll.deadline).thenCompose(ignored -> sendPoll(route, poll));
        }

        /** Whether the link has dialed and has an open channel, so a request on it waits for no dial. */
        synchronized boolean isOpen() {
            return connecting != null && connecting.isDone() && connection.hasOpenChannel();
        }

        private CompletableFuture<ByteBuf> sendPoll(Route route, RoutedPoll poll) {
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
            return dispatchDataExchange(data, attached.generation, poll);
        }

        private CompletableFuture<Void> prepare(Route route, long deadline) {
            CompletableFuture<Void> ready;
            AsyncTcpConnection created = null;
            synchronized (this) {
                if (isStopped()) {
                    return CompletableFuture.failedFuture(stoppedError());
                }
                if (closed) {
                    return CompletableFuture.failedFuture(notAccepted());
                }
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
                if (isStopped()) {
                    return CompletableFuture.failedFuture(stoppedError());
                }
                if (closed || data == null) {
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
                                    : TcpConnectionSupport.findServerError(error);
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
                closed = true;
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
                dialing.completeExceptionally(notAccepted());
            }
            return previous == null || previous == keep ? CompletableFuture.completedFuture(null) : previous.close();
        }
    }

    private enum RouterState {
        OPEN,
        CLOSING,
        DISCONNECTED,
        CLOSED
    }

    private record RouteLookupKey(TargetKey target, long generation) {}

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
            long refreshedAtNanos,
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
                    refreshedAtNanos,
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
