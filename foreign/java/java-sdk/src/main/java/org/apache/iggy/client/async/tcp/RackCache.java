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
import org.apache.iggy.exception.IggyMalformedResponseException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.LongFunction;

/**
 * What a client with a rack knows about the racks of a cluster: the rack of each node, the in-sync replicas of each
 * partition that it reads, and the nodes and partitions that read from their primary for a while. Mirrors RackCache in
 * core/sdk/src/driver/racks.rs. Times are {@link System#nanoTime()} values. A thread that holds this monitor takes no
 * other, and {@link #balancedPartitions} asks the router for its primaries between two holds of it, so this monitor
 * can come after the monitor of the router, never before it.
 */
final class RackCache {
    /** How long the racks of the nodes and the in-sync replicas of a topic stay cached. */
    static final long RACKS_TTL_NANOS = TimeUnit.SECONDS.toNanos(30);

    /**
     * How long a failed lookup waits before the next one, shorter than {@link #RACKS_TTL_NANOS} so a transient failure
     * does not keep the reads on the primaries for the whole cache interval.
     */
    static final long RACKS_RETRY_NANOS = TimeUnit.SECONDS.toNanos(1);

    /** The most topics that the cache holds, as in the other SDKs. A new topic beyond it drops the oldest one. */
    static final int RACK_CACHE_TOPICS_MAX = 4096;

    /** How long a node that failed a read, or a partition whose replica refused one, reads from its primary. */
    static final long REPLICA_READ_PAUSE_NANOS = TimeUnit.SECONDS.toNanos(30);

    /** A send learns the primary of its partition, so the preferred partitions follow the routes soon. */
    static final long BALANCED_PARTITIONS_TTL_NANOS = TimeUnit.SECONDS.toNanos(1);

    private Map<Integer, String> nodes = Map.of();
    private final Due nodesDue = new Due();
    // By the encoded stream and topic identifiers, as the caller spelled them, in the order they were first cached.
    private final Map<TargetKey, TopicRacks> topics = new LinkedHashMap<>();
    private final Map<Integer, Long> pausedNodes = new HashMap<>();
    // Hands out every destinations generation, so a value never comes back for another set of destinations.
    private long destinations;
    private long nodesGeneration;

    /**
     * Whether the racks of the nodes need a lookup, which the caller then owes. The claim lasts {@link
     * #RACKS_TTL_NANOS}, so concurrent callers do not all ask.
     */
    synchronized boolean claimNodes(long now) {
        return nodesDue.claim(now);
    }

    synchronized void setNodes(Map<Integer, String> racks) {
        if (!nodes.equals(racks)) {
            nodesGeneration = ++destinations;
        }
        nodes = Map.copyOf(racks);
        topics.values().forEach(topic -> topic.balanced = null);
    }

    /**
     * Keeps the cached racks of the nodes after a failed lookup, and makes the next lookup due after {@link
     * #RACKS_RETRY_NANOS}.
     */
    synchronized void retryNodes(long now) {
        nodesDue.retry(now);
    }

    /** Whether any node sits in {@code rack}. */
    synchronized boolean hasRack(String rack) {
        return nodes.containsValue(rack);
    }

    /** Whether the in-sync replicas of the topic need a lookup, which the caller then owes, as {@link #claimNodes}. */
    synchronized boolean claimTopic(TargetKey topic, long now) {
        return topic(topic).inSyncDue.claim(now);
    }

    synchronized void setTopic(TargetKey topic, Map<Long, List<Integer>> inSync) {
        TopicRacks racks = topic(topic);
        if (!racks.inSync.equals(inSync)) {
            racks.generation = ++destinations;
        }
        racks.inSync = Map.copyOf(inSync);
    }

    /** Keeps the cached in-sync replicas of the topic after a failed lookup, as {@link #retryNodes}. */
    synchronized void retryTopic(TargetKey topic, long now) {
        topic(topic).inSyncDue.retry(now);
    }

    /**
     * The node that a read of the partition goes to: its primary when the primary is in {@code rack}, else an in-sync
     * replica in {@code rack} that is not paused, else its primary. The partitions of one primary spread over the
     * replicas in the rack by partition id.
     */
    synchronized int readNode(String rack, TargetKey topic, long partition, int primary, long now) {
        return readNodeOf(rack, topics.get(topic), partition, primary, now);
    }

    /**
     * The node that reads each of {@code partitions}, as {@link #readNode} picks it from the primary at the same index
     * of {@code primaries}, or -1 where that primary is -1.
     */
    synchronized int[] readNodes(String rack, TargetKey topic, List<Long> partitions, int[] primaries, long now) {
        TopicRacks racks = topics.get(topic);
        int[] readers = new int[primaries.length];
        for (int index = 0; index < primaries.length; index++) {
            int primary = primaries[index];
            readers[index] = primary < 0 ? primary : readNodeOf(rack, racks, partitions.get(index), primary, now);
        }
        return readers;
    }

    /**
     * The one node in {@code rack} other than a primary that reads every one of {@code partitions}, as {@link
     * #readNode} picks it from the primary at the same index of {@code primaries}, or -1 if a primary is -1, a
     * partition reads from its primary, or the partitions read on different nodes. Such a split moves the destinations
     * generation of the topic, so a reader that grouped the partitions groups them again.
     */
    synchronized int sharedReader(String rack, TargetKey topic, List<Long> partitions, int[] primaries, long now) {
        for (int primary : primaries) {
            if (primary < 0) {
                return -1;
            }
        }
        TopicRacks racks = topics.get(topic);
        int reader = -1;
        boolean offPrimary = false;
        for (int index = 0; index < primaries.length; index++) {
            int node = readNodeOf(rack, racks, partitions.get(index), primaries[index], now);
            if (reader >= 0 && node != reader) {
                topic(topic).generation = ++destinations;
                return -1;
            }
            reader = node;
            offPrimary |= node != primaries[index];
        }
        return offPrimary ? reader : -1;
    }

    /**
     * A value that changes whenever the reads of the topic may go to other nodes: the racks of the nodes or the
     * in-sync replicas of the topic changed, or the partitions of one fetch no longer read on one node.
     */
    synchronized long destinationsGeneration(TargetKey topic) {
        TopicRacks racks = topics.get(topic);
        return Math.max(nodesGeneration, racks == null ? 0 : racks.generation);
    }

    synchronized void pauseNode(int node, long now) {
        pausedNodes.values().removeIf(until -> !isPaused(until, now));
        pausedNodes.put(node, now + REPLICA_READ_PAUSE_NANOS);
    }

    synchronized void pausePartitions(TargetKey topic, Collection<Long> partitions, long now) {
        Map<Long, Long> paused = topic(topic).paused;
        paused.values().removeIf(until -> !isPaused(until, now));
        partitions.forEach(partition -> paused.put(partition, now + REPLICA_READ_PAUSE_NANOS));
    }

    /**
     * The partitions of a topic of {@code count} that a balanced send prefers, as {@link #preferredPartitions} picks
     * them from the primaries that {@code primariesOf} gives for the partitions below the count, -1 for one that it
     * does not know. Recomputed at most every {@link #BALANCED_PARTITIONS_TTL_NANOS}, and only then does {@code
     * primariesOf} run, without this monitor.
     */
    List<Long> balancedPartitions(String rack, TargetKey topic, long count, long now, LongFunction<int[]> primariesOf) {
        synchronized (this) {
            TopicRacks racks = topics.get(topic);
            if (racks != null
                    && racks.balanced != null
                    && racks.balanced.count == count
                    && now - racks.balanced.due < 0) {
                return racks.balanced.partitions;
            }
        }
        int[] primaries = primariesOf.apply(count);
        synchronized (this) {
            Preferred preferred = preferredPartitions(count, partition -> {
                int primary = primaries[(int) partition];
                return primary < 0 ? null : inRack(primary, rack);
            });
            // While the sends still learn primaries, each one changes the choice.
            if (preferred.everyPrimaryKnown()) {
                topic(topic).balanced =
                        new BalancedPartitions(count, now + BALANCED_PARTITIONS_TTL_NANOS, preferred.partitions());
            }
            return preferred.partitions();
        }
    }

    /**
     * The partitions below {@code count} that a balanced send prefers, and whether every primary was known. It prefers
     * those that {@code inRack} places in the rack of the client, and those whose primary is not known yet, a null,
     * so that a send learns it. None when no known primary is in the rack, so the sends spread over every partition.
     */
    static Preferred preferredPartitions(long count, InRack inRack) {
        List<Long> preferred = new ArrayList<>();
        boolean local = false;
        boolean known = true;
        for (long partition = 0; partition < count; partition++) {
            Boolean placed = inRack.of(partition);
            if (placed == null) {
                known = false;
                preferred.add(partition);
            } else if (placed) {
                local = true;
                preferred.add(partition);
            }
        }
        return new Preferred(local ? List.copyOf(preferred) : List.of(), known);
    }

    /**
     * Reads a GetNodeRacks reply: {@code [count:u8]}, then count of {@code [node_id:u8][rack_len:u8][rack]}, the node
     * ids strictly ascending.
     *
     * @throws IggyMalformedResponseException if the reply does not hold exactly that
     */
    static Map<Integer, String> readNodeRacks(ByteBuf reply) {
        ByteBuf fields = reply.duplicate();
        if (!fields.isReadable()) {
            throw new IggyMalformedResponseException("Node racks reply has no count");
        }
        int count = fields.readUnsignedByte();
        Map<Integer, String> racks = new HashMap<>(count);
        int previous = -1;
        for (int index = 0; index < count; index++) {
            if (fields.readableBytes() < 2) {
                throw new IggyMalformedResponseException("Node racks reply ends inside a node");
            }
            int node = fields.readUnsignedByte();
            int length = fields.readUnsignedByte();
            if (node <= previous || fields.readableBytes() < length) {
                throw new IggyMalformedResponseException("Node racks reply has a node out of order or cut short");
            }
            previous = node;
            racks.put(
                    node,
                    fields.readCharSequence(length, StandardCharsets.UTF_8).toString());
        }
        if (fields.isReadable()) {
            throw new IggyMalformedResponseException(
                    "Node racks reply has " + fields.readableBytes() + " bytes past its nodes");
        }
        return racks;
    }

    private int readNodeOf(String rack, TopicRacks racks, long partition, int primary, long now) {
        if (racks == null || inRack(primary, rack) || isPaused(racks.paused.get(partition), now)) {
            return primary;
        }
        List<Integer> members = racks.inSync.getOrDefault(partition, List.of());
        int local = 0;
        for (int node : members) {
            if (readsLocally(node, primary, rack, now)) {
                local++;
            }
        }
        if (local == 0) {
            return primary;
        }
        int pick = (int) (partition % local);
        for (int node : members) {
            if (readsLocally(node, primary, rack, now) && pick-- == 0) {
                return node;
            }
        }
        return primary;
    }

    private boolean readsLocally(int node, int primary, String rack, long now) {
        return node != primary && inRack(node, rack) && !isPaused(pausedNodes.get(node), now);
    }

    private boolean inRack(int node, String rack) {
        return rack.equals(nodes.get(node));
    }

    private static boolean isPaused(Long until, long now) {
        return until != null && now - until < 0;
    }

    private TopicRacks topic(TargetKey topic) {
        TopicRacks racks = topics.get(topic);
        if (racks == null) {
            if (topics.size() >= RACK_CACHE_TOPICS_MAX) {
                Iterator<TopicRacks> oldest = topics.values().iterator();
                oldest.next();
                oldest.remove();
            }
            racks = new TopicRacks();
            topics.put(topic, racks);
        }
        return racks;
    }

    /** Whether the primary of a partition is in the rack of the client, or null if the client does not know it. */
    @FunctionalInterface
    interface InRack {
        Boolean of(long partition);
    }

    record Preferred(List<Long> partitions, boolean everyPrimaryKnown) {}

    private record BalancedPartitions(long count, long due, List<Long> partitions) {}

    private static final class TopicRacks {
        private Map<Long, List<Integer>> inSync = Map.of();
        private final Due inSyncDue = new Due();
        // The partitions that read from their primary until the instant.
        private final Map<Long, Long> paused = new HashMap<>();
        private BalancedPartitions balanced;
        private long generation;
    }

    /** When a lookup is due again, or due at once before the first. */
    private static final class Due {
        private boolean claimed;
        private long at;

        boolean claim(long now) {
            if (claimed && now - at < 0) {
                return false;
            }
            claimed = true;
            at = now + RACKS_TTL_NANOS;
            return true;
        }

        void retry(long now) {
            claimed = true;
            at = now + RACKS_RETRY_NANOS;
        }
    }
}
