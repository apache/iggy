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
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * The reads and sends of a client in a rack: a fetch that needs no primary goes to an in-sync replica in the rack of
 * the client, and a balanced send prefers the partitions whose primary is in it. Without a rack nothing here sends a
 * request. Mirrors core/sdk/src/driver/racks.rs.
 */
final class RackRouting {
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
     * returned future never fails: a failed lookup leaves them empty until the next expiry, so the reads meanwhile go
     * to the primaries.
     *
     * @param topic the encoded stream and topic identifiers
     */
    CompletableFuture<Void> refresh(byte[] topic, long deadline) {
        if (clientRack == null) {
            return CompletableFuture.completedFuture(null);
        }
        return refreshNodes(deadline).thenCompose(ignored -> {
            TargetKey key = TargetKey.of(topic);
            if (!cache.claimTopic(key, System.nanoTime())) {
                return CompletableFuture.<Void>completedFuture(null);
            }
            return inSyncReplicas(topic, deadline).<Void>handle((inSync, error) -> {
                if (error != null) {
                    log.debug("Failed to read the in-sync replicas of a topic: {}", PollRouter.unwrap(error));
                }
                cache.setTopic(key, error == null ? inSync : Map.of());
                return null;
            });
        });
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
        return refreshNodes(deadline)
                .thenApply(ignored -> cache.balancedPartitions(
                        rack,
                        TargetKey.of(topic),
                        count,
                        System.nanoTime(),
                        partition -> router.cachedPrimary(topic, partition)));
    }

    /**
     * The replica in the rack of the client that reads every one of {@code partitions}, or -1 if a partition reads from
     * its primary, has no cached primary, or reads elsewhere than the others. The caller checks that the fetch stores
     * no offset and starts at no stored one, which only the primary holds.
     *
     * @param topic the encoded stream and topic identifiers
     */
    int replicaFor(byte[] topic, List<Long> partitions) {
        String rack = clientRack;
        if (rack == null) {
            return -1;
        }
        TargetKey key = TargetKey.of(topic);
        long now = System.nanoTime();
        int reader = -1;
        boolean offPrimary = false;
        for (long partition : partitions) {
            int primary = router.cachedPrimary(topic, partition);
            if (primary < 0) {
                return -1;
            }
            int node = cache.readNode(rack, key, partition, primary, now);
            if (reader >= 0 && reader != node) {
                return -1;
            }
            reader = node;
            offPrimary |= node != primary;
        }
        return offPrimary ? reader : -1;
    }

    /**
     * Sends the fetch whose body is {@code payload} once to {@code replica} as FetchMessagesFromReplica, which takes
     * the same body and gives the same reply. Unlike the primary path, it never tries again and never waits for the
     * link of the replica to dial, because the primary can serve what the replica could not.
     */
    CompletableFuture<ByteBuf> fetch(int replica, ByteBuf payload, long deadline) {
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
                    result.completeExceptionally(PollRouter.unwrap(error));
                }
                return;
            }
            CompletableFuture<ByteBuf> reply = connection.sendRouted(
                    FETCH_FROM_REPLICA, payload, 0, deadline, new AsyncTcpConnection.TransientFailoverState());
            step.set(reply);
            if (result.isDone()) {
                reply.cancel(false);
            }
            reply.whenComplete((body, failed) -> {
                if (failed != null) {
                    result.completeExceptionally(PollRouter.unwrap(failed));
                } else if (!result.complete(body)) {
                    body.release();
                }
            });
        });
        return result;
    }

    /** Makes the reads of {@code replica} go to their primaries for a while, after it failed one. */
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
        return PollRouter.unwrap(error) instanceof IggyServerException server
                && (server.getRawErrorCode() == IggyErrorCode.UNAUTHENTICATED.getCode()
                        || server.getRawErrorCode() == IggyErrorCode.STALE_CLIENT.getCode()
                        || server.getRawErrorCode() == IggyErrorCode.SESSION_MISMATCH.getCode());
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
                    result.completeExceptionally(PollRouter.unwrap(failed));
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
            Map<Integer, List<Long>> byReader = new LinkedHashMap<>();
            for (long partition : group) {
                int primary = router.cachedPrimary(topic, partition);
                int reader = primary < 0 ? primary : cache.readNode(rack, key, partition, primary, now);
                byReader.computeIfAbsent(reader, ignored -> new ArrayList<>()).add(partition);
            }
            byReader.values().forEach(readers -> split.add(List.copyOf(readers)));
        }
        return List.copyOf(split);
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
            Map<Integer, String> nodes = Map.of();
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
                log.debug("Failed to read the racks of the nodes: {}", PollRouter.unwrap(failure));
            }
            cache.setNodes(nodes);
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
        return AsyncTcpConnection.mapResponse(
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
