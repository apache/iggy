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
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.serde.BytesDeserializer;
import org.apache.iggy.serde.BytesSerializer;
import org.apache.iggy.serde.CommandCode;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageQuery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * The reads and sends of a client in a rack: a fetch that needs no primary goes to an in-sync replica in the rack of
 * the client, and a balanced send prefers the partitions whose primary is in it. Without a rack nothing here sends a
 * request. Mirrors core/sdk/src/driver/racks.rs.
 */
final class RackRouting {
    /**
     * How long a read or a send waits for the rack lookups that it started before it goes on with the last known
     * racks. The lookups run on and update the caches, so a silent metadata primary delays one call per interval by
     * at most this, and never fails it.
     */
    static final long REFRESH_BUDGET_NANOS = TimeUnit.MILLISECONDS.toNanos(500);

    private static final Logger log = LoggerFactory.getLogger(RackRouting.class);

    private static final int FETCH_FROM_REPLICA = CommandCode.Messages.FETCH_MESSAGES_FROM_REPLICA.getValue();

    private final Supplier<AsyncTcpConnection> coordinator;
    private final PollRouter router;
    private final RackCache cache = new RackCache();
    private volatile String clientRack;

    RackRouting(Supplier<AsyncTcpConnection> coordinator, PollRouter router) {
        this.coordinator = coordinator;
        this.router = router;
    }

    /** Names the rack of the client, or null for none. */
    void clientRack(String rack) {
        clientRack = rack;
    }

    boolean hasRack() {
        return clientRack != null;
    }

    /**
     * Looks the racks of the nodes and the in-sync replicas of the topic up again once their cache expired. The
     * returned future never fails, and completes once both lookups ended or {@link #REFRESH_BUDGET_NANOS} passed. A
     * failed lookup keeps the last racks and runs again sooner, so a transient failure does not send every read to the
     * primaries for the whole cache interval. A cancel of the returned future leaves the lookups to end and to set what
     * they found.
     *
     * @param topic the encoded stream and topic identifiers
     */
    CompletableFuture<Void> refresh(byte[] topic, long deadline) {
        String rack = clientRack;
        if (rack == null) {
            return CompletableFuture.completedFuture(null);
        }
        return withinBudget(
                refreshNodes(deadline).thenCompose(ignored -> refreshTopic(rack, topic, deadline)), deadline);
    }

    /**
     * The readiness groups of {@link PollRouter#readinessGroups}, each split by the node that reads its partitions.
     * Every group still shares one primary.
     *
     * @param topic the encoded stream and topic identifiers
     */
    CompletableFuture<List<List<Long>>> readinessGroups(
            byte[] topic, List<Long> partitions, long deadline, AsyncTcpConnection.TransientFailoverState state) {
        String rack = clientRack;
        if (rack == null) {
            return router.readinessGroups(topic, partitions, deadline, state);
        }
        return after(
                refresh(topic, deadline),
                () -> router.readinessGroups(topic, partitions, deadline, state)
                        .thenApply(groups -> splitByReader(rack, topic, groups)));
    }

    /**
     * The partitions of a topic of {@code count} that a balanced send prefers: those whose primary, as the client last
     * saw it, is in the rack of the client, and those whose primary it has not seen yet. Empty without a rack, or when
     * no primary that it saw is in the rack, so the sends spread over every partition.
     *
     * @param topic the encoded stream and topic identifiers
     */
    CompletableFuture<List<Long>> balancedPartitions(byte[] topic, long count, long deadline) {
        String rack = clientRack;
        if (rack == null) {
            return CompletableFuture.completedFuture(List.of());
        }
        // A primary whose route went stale, or that answered nothing of its partition for the interval, counts as
        // unknown, so a send to it learns whether the partition moved into the rack.
        return withinBudget(refreshNodes(deadline), deadline).thenApply(ignored -> {
            long now = System.nanoTime();
            return cache.balancedPartitions(
                    rack,
                    TargetKey.of(topic),
                    count,
                    now,
                    partitions -> router.confirmedPrimaries(topic, partitions, RackCache.RACKS_TTL_NANOS, now));
        });
    }

    /**
     * The replica in the rack of the client that reads every one of {@code partitions}, or -1 if a partition reads from
     * its primary, has no cached primary, or reads elsewhere than the others, as {@link RackCache#sharedReader} decides.
     * The caller checks that the fetch stores no offset and starts at no stored one, which only the primary holds.
     *
     * @param topic the encoded stream and topic identifiers
     */
    int replicaFor(byte[] topic, List<Long> partitions) {
        String rack = clientRack;
        if (rack == null) {
            return -1;
        }
        return cache.sharedReader(
                rack, TargetKey.of(topic), partitions, router.cachedPrimaries(topic, partitions), System.nanoTime());
    }

    /**
     * Whether the fetch whose body is {@code payload} reads {@code partitions} on a replica in the rack of the client, as
     * {@link #replicaFor} tells from the caches before the fetch refreshes them. The routes of such a fetch serve it also
     * once idle. The fetch never goes to their primaries, so those never answer it, and each route would otherwise go
     * idle after {@link RouteWatch#ROUTE_IDLE_MAX_NANOS} and cost a lookup of its partition every few seconds. The
     * replica checks the route that the read names, and a partition that it refuses reads from its primary, whose
     * NOT_PRIMARY marks the route stale. A route that went stale, that a new session or newer metadata made invalid, or
     * that the cache dropped is still looked up again. Mirrors usable_for_replica in core/sdk/src/driver/route_cache.rs.
     *
     * @param topic the encoded stream and topic identifiers
     */
    boolean readsInRack(ByteBuf payload, byte[] topic, List<Long> partitions) {
        return hasRack() && FetchMessages.readsOnReplicas(payload) && replicaFor(topic, partitions) >= 0;
    }

    /**
     * The {@link RackCache#destinationsGeneration} of the topic, which a reader compares with the one of its last
     * grouping. Constant without a rack, whose reads always go to the primaries.
     *
     * @param topic the encoded stream and topic identifiers
     */
    long destinationsGeneration(byte[] topic) {
        return clientRack == null ? 0 : cache.destinationsGeneration(TargetKey.of(topic));
    }

    /**
     * Sends the fetch whose body is {@code payload} once to {@code replica} as FetchMessagesFromReplica, which takes
     * the same body and gives the same reply. Unlike the primary path, it never tries again and never waits for the
     * link of the replica to dial, because the primary can serve what the replica could not. Before anything is sent,
     * a sign-in or a sign-out of the caller since {@code state} started ends it with 40, and a {@link
     * #sessionGeneration} other than {@code generation} with code 58.
     *
     * @param state the state of this read alone, in the lineage of the call
     */
    CompletableFuture<ByteBuf> fetch(
            int replica,
            ByteBuf payload,
            long deadline,
            long generation,
            AsyncTcpConnection.TransientFailoverState state) {
        CompletableFuture<ByteBuf> result = new CompletableFuture<>();
        CompletableFuture<AsyncTcpConnection> link;
        try {
            link = router.replicaLink(replica, deadline, false);
        } catch (RuntimeException error) {
            payload.release();
            result.completeExceptionally(error);
            return result;
        }
        AtomicReference<CompletableFuture<?>> step = new AtomicReference<>(link);
        result.whenComplete((body, error) -> {
            if (result.isCancelled()) {
                step.get().cancel(false);
            }
        });
        link.whenComplete((connection, error) -> {
            if (error != null || result.isDone()) {
                payload.release();
                if (error != null) {
                    result.completeExceptionally(PollPayloads.unwrap(error));
                }
                return;
            }
            send(connection, payload, deadline, generation, state, result, step);
        });
        return result;
    }

    /** Sends the read of {@link #fetch} on the link of its replica, unless {@link #sessionChanged} ends it first. */
    private void send(
            AsyncTcpConnection connection,
            ByteBuf payload,
            long deadline,
            long generation,
            AsyncTcpConnection.TransientFailoverState state,
            CompletableFuture<ByteBuf> result,
            AtomicReference<CompletableFuture<?>> step) {
        RuntimeException changed = sessionChanged(generation, state);
        if (changed != null) {
            payload.release();
            result.completeExceptionally(changed);
            return;
        }
        CompletableFuture<ByteBuf> reply = connection.sendRouted(FETCH_FROM_REPLICA, payload, 0, deadline, state);
        step.set(reply);
        if (result.isDone()) {
            reply.cancel(false);
        }
        reply.whenComplete((body, failed) -> {
            if (failed != null) {
                result.completeExceptionally(PollPayloads.unwrap(failed));
            } else if (!result.complete(body)) {
                body.release();
            }
        });
    }

    /**
     * The failure of a read whose caller signed in or out since {@code state} started, or whose session is no longer
     * the one of {@code generation}, else null.
     */
    private RuntimeException sessionChanged(long generation, AsyncTcpConnection.TransientFailoverState state) {
        if (state.signedOut()) {
            return state.lineageEnded(null);
        }
        // sendRouted compares its generation with the one of the link, which a link that follows the session of the
        // client counts on its own, so the generation of the caller is compared here, as cacheRoute in the router
        // does. The lineage of state also stops the frame under the monitors of the session.
        return sessionGeneration() != generation ? PollRouter.notAccepted() : null;
    }

    /** Makes the reads of {@code replica} go to their primaries for a while, after it failed one or never answered. */
    void pauseNode(int replica, Throwable error) {
        log.debug(
                "Replica {} failed a read in the rack of the client, so the reads go to the primaries for a while",
                replica,
                error);
        cache.pauseNode(replica, System.nanoTime());
    }

    /**
     * Makes the reads of {@code partitions} go to their primaries for a while, after a replica refused them. Their
     * routes stay, because their primaries did not move.
     */
    void pausePartitions(byte[] topic, List<Long> partitions) {
        cache.pausePartitions(TargetKey.of(topic), partitions, System.nanoTime());
    }

    /**
     * Makes the reads of {@code partitions} go to their primaries for a while, after {@code replica} refused a read of
     * them for their topic or for the user, which the primary refuses the same way. The replica still reads the other
     * topics in the rack.
     */
    void pauseRefusedTopic(int replica, byte[] topic, List<Long> partitions, Throwable error) {
        log.debug(
                "Replica {} refused a read of the topic in the rack of the client, so its partitions read from their"
                        + " primaries for a while",
                replica,
                error);
        pausePartitions(topic, partitions);
    }

    /** Whether the client holds a session now, so a read on a replica waits for no sign-in. */
    boolean signedIn() {
        return coordinator.get().isAuthenticated();
    }

    /** The generation of the session of the client, which a new session epoch or a reset of the session raises. */
    long sessionGeneration() {
        return coordinator.get().sessionOwner().generation();
    }

    /**
     * Whether {@code error} says that the session of the client is gone, which the primary path recovers. It says
     * nothing of the replica.
     */
    static boolean isSessionError(Throwable error) {
        return PollPayloads.unwrap(error) instanceof IggyServerException server
                && (server.getRawErrorCode() == IggyErrorCode.UNAUTHENTICATED.getCode()
                        || server.getRawErrorCode() == IggyErrorCode.STALE_CLIENT.getCode()
                        || server.getRawErrorCode() == IggyErrorCode.SESSION_MISMATCH.getCode());
    }

    /**
     * Whether {@code error} refuses a read for its topic or for the user, not for the health of the replica. Mirrors
     * refuses_topic in core/sdk/src/driver.rs.
     */
    static boolean refusesTopic(Throwable error) {
        if (!(PollPayloads.unwrap(error) instanceof IggyServerException server)) {
            return false;
        }
        int code = server.getRawErrorCode();
        return code == IggyErrorCode.UNAUTHORIZED.getCode()
                || code == IggyErrorCode.STREAM_ID_NOT_FOUND.getCode()
                || code == IggyErrorCode.STREAM_NAME_NOT_FOUND.getCode()
                || code == IggyErrorCode.TOPIC_ID_NOT_FOUND.getCode()
                || code == IggyErrorCode.TOPIC_NAME_NOT_FOUND.getCode();
    }

    /**
     * Runs {@code next} once {@code first} ended, also with an error. A cancel of the returned future cancels the step
     * that runs.
     */
    static <T> CompletableFuture<T> after(CompletableFuture<?> first, Supplier<CompletableFuture<T>> next) {
        CompletableFuture<T> result = new CompletableFuture<>();
        AtomicReference<CompletableFuture<?>> step = new AtomicReference<>(first);
        result.whenComplete((value, error) -> {
            if (result.isCancelled()) {
                step.get().cancel(false);
            }
        });
        first.whenComplete((ignored, error) -> {
            if (result.isDone()) {
                return;
            }
            CompletableFuture<T> second;
            try {
                second = next.get();
            } catch (RuntimeException failure) {
                result.completeExceptionally(failure);
                return;
            }
            step.set(second);
            if (result.isDone()) {
                second.cancel(false);
            }
            second.whenComplete((value, failed) -> {
                if (failed != null) {
                    result.completeExceptionally(PollPayloads.unwrap(failed));
                } else {
                    result.complete(value);
                }
            });
        });
        return result;
    }

    private List<List<Long>> splitByReader(String rack, byte[] topic, List<List<Long>> groups) {
        TargetKey key = TargetKey.of(topic);
        long now = System.nanoTime();
        List<List<Long>> split = new ArrayList<>(groups.size());
        for (List<Long> group : groups) {
            int[] readers = cache.readNodes(rack, key, group, router.cachedPrimaries(topic, group), now);
            Map<Integer, List<Long>> byReader = new LinkedHashMap<>();
            for (int index = 0; index < readers.length; index++) {
                byReader.computeIfAbsent(readers[index], ignored -> new ArrayList<>())
                        .add(group.get(index));
            }
            byReader.values().forEach(partitions -> split.add(List.copyOf(partitions)));
        }
        return List.copyOf(split);
    }

    /**
     * {@code lookup}, which also completes, without an error, once {@link #REFRESH_BUDGET_NANOS} or the deadline
     * passed. A cancel of the returned future leaves {@code lookup} running.
     */
    private CompletableFuture<Void> withinBudget(CompletableFuture<Void> lookup, long deadline) {
        if (lookup.isDone()) {
            return lookup;
        }
        CompletableFuture<Void> bounded = new CompletableFuture<>();
        lookup.whenComplete((ignored, error) -> bounded.complete(null));
        long wait = Math.min(REFRESH_BUDGET_NANOS, deadline - System.nanoTime());
        if (wait <= 0) {
            bounded.complete(null);
            return bounded;
        }
        try {
            var timer =
                    coordinator.get().eventLoop().schedule(() -> bounded.complete(null), wait, TimeUnit.NANOSECONDS);
            bounded.whenComplete((ignored, error) -> timer.cancel(false));
        } catch (RuntimeException rejected) {
            // A loop that shut down runs no timer, so the call goes on with the racks it has.
            bounded.complete(null);
        }
        return bounded;
    }

    private CompletableFuture<Void> refreshNodes(long deadline) {
        if (!cache.claimNodes(System.nanoTime())) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<ByteBuf> reply;
        try {
            reply = coordinator.get().send(CommandCode.System.GET_NODE_RACKS.getValue(), Unpooled.buffer(0), deadline);
        } catch (RuntimeException error) {
            reply = CompletableFuture.failedFuture(error);
        }
        return reply.handle((body, error) -> {
            Map<Integer, String> nodes = null;
            Throwable failure = error;
            if (body != null) {
                try {
                    nodes = RackCache.readNodeRacks(body);
                } catch (RuntimeException malformed) {
                    failure = malformed;
                } finally {
                    body.release();
                }
            }
            if (failure != null) {
                log.debug(
                        "Failed to read the racks of the nodes: {}. Keeping the last racks",
                        PollPayloads.unwrap(failure).toString());
                cache.retryNodes(System.nanoTime());
            } else {
                cache.setNodes(nodes);
            }
            return null;
        });
    }

    private CompletableFuture<Void> refreshTopic(String rack, byte[] topic, long deadline) {
        // No node sits in the rack of the client, so every read goes to a primary and the in-sync replicas never
        // decide one.
        if (!cache.hasRack(rack)) {
            return CompletableFuture.completedFuture(null);
        }
        TargetKey key = TargetKey.of(topic);
        if (!cache.claimTopic(key, System.nanoTime())) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Map<Long, List<Integer>>> lookup;
        try {
            lookup = inSyncReplicas(topic, deadline);
        } catch (RuntimeException error) {
            lookup = CompletableFuture.failedFuture(error);
        }
        return lookup.handle((inSync, error) -> {
            if (error == null) {
                cache.setTopic(key, inSync);
                return null;
            }
            Throwable failure = PollPayloads.unwrap(error);
            // A missing permission is not transient, so it keeps the whole interval rather than a retry each second.
            if (failure instanceof IggyServerException server
                    && server.getRawErrorCode() == IggyErrorCode.UNAUTHORIZED.getCode()) {
                log.warn(
                        "A client with a rack cannot list the in-sync replicas of a topic: {}. The client rack needs"
                                + " the read_topic permission, so the reads go to the primaries",
                        failure.getMessage());
            } else {
                log.debug(
                        "Failed to read the in-sync replicas of a topic: {}. Keeping the last map", failure.toString());
                cache.retryTopic(key, System.nanoTime());
            }
            return null;
        });
    }

    /** The in-sync replicas of each partition of the topic, read page by page. */
    private CompletableFuture<Map<Long, List<Integer>>> inSyncReplicas(byte[] topic, long deadline) {
        var state = router.startCall();
        return PageReads.<Partition>readWholeList(query -> partitionsPage(topic, query, deadline, state.nextHistory()))
                .thenApply(partitions -> {
                    Map<Long, List<Integer>> inSync = new HashMap<>();
                    partitions.forEach(partition -> inSync.put(partition.id(), partition.inSyncMembers()));
                    return inSync;
                });
    }

    private CompletableFuture<Page<Partition>> partitionsPage(
            byte[] topic, PageQuery query, long deadline, AsyncTcpConnection.TransientFailoverState state) {
        ByteBuf page = BytesSerializer.toPageRequest(new NamedPageQuery(query));
        ByteBuf payload = Unpooled.buffer(topic.length + page.readableBytes());
        try {
            payload.writeBytes(topic).writeBytes(page);
        } finally {
            page.release();
        }
        return TcpConnectionSupport.mapResponse(
                coordinator.get().send(CommandCode.Partition.GET_ALL.getValue(), payload, deadline, state),
                response -> {
                    try {
                        return BytesDeserializer.readPage(response, BytesDeserializer::readPartition);
                    } finally {
                        response.release();
                    }
                });
    }
}
