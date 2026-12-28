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
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongFunction;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The read node, pauses, balanced preference and lookups of a client in a rack, pinned to core/sdk/src/driver. */
class RackCacheTest {
    private static final String RACK = "zone-a";
    private static final int PRIMARY = 0;
    private static final TargetKey TOPIC = TargetKey.of(new byte[] {1, 4, 1, 0, 0, 0, 1, 4, 2, 0, 0, 0});
    private static final long NOW = 1_000;
    // The cap of the rack cache of every SDK.
    private static final int MAX_TOPICS = 4096;

    /** Node 0 in zone-b, nodes 1 and 2 in zone-a, node 3 in zone-c, and each partition below four in sync on all. */
    private static RackCache cache() {
        RackCache cache = new RackCache();
        cache.setNodes(Map.of(0, "zone-b", 1, RACK, 2, RACK, 3, "zone-c"));
        List<Integer> everyNode = List.of(0, 1, 2, 3);
        cache.setTopic(TOPIC, Map.of(0L, everyNode, 1L, everyNode, 2L, everyNode, 3L, everyNode));
        return cache;
    }

    @Test
    void shouldSpreadPartitionsOverTheInSyncReplicasInTheRack() {
        RackCache cache = cache();

        List<Integer> nodes = LongStream.range(0, 4)
                .mapToObj(partition -> cache.readNode(RACK, TOPIC, partition, PRIMARY, NOW))
                .toList();

        assertThat(nodes).containsExactly(1, 2, 1, 2);
    }

    @Test
    void shouldReadFromAPrimaryInTheRack() {
        RackCache cache = cache();

        assertThat(cache.readNode(RACK, TOPIC, 1, 2, NOW)).isEqualTo(2);
        assertThat(cache.readNode("zone-c", TOPIC, 1, PRIMARY, NOW)).isEqualTo(3);
        assertThat(cache.readNode("zone-d", TOPIC, 1, PRIMARY, NOW)).isEqualTo(PRIMARY);
    }

    @Test
    void shouldSkipAReplicaOutOfSync() {
        RackCache cache = cache();
        cache.setTopic(TOPIC, Map.of(0L, List.of(0, 2, 3)));

        assertThat(cache.readNode(RACK, TOPIC, 0, PRIMARY, NOW)).isEqualTo(2);
        assertThat(cache.readNode(RACK, TOPIC, 1, PRIMARY, NOW)).isEqualTo(PRIMARY);
    }

    @Test
    void shouldReadElsewhereThanAPausedNodeOrPartitionUntilThePauseEnds() {
        RackCache cache = cache();
        cache.pauseNode(1, NOW);
        cache.pausePartitions(TOPIC, List.of(1L), NOW);

        assertThat(cache.readNode(RACK, TOPIC, 0, PRIMARY, NOW)).isEqualTo(2);
        assertThat(cache.readNode(RACK, TOPIC, 1, PRIMARY, NOW)).isEqualTo(PRIMARY);
        long later = NOW + RackCache.REPLICA_READ_PAUSE_NANOS;
        assertThat(cache.readNode(RACK, TOPIC, 0, PRIMARY, later)).isEqualTo(1);
        assertThat(cache.readNode(RACK, TOPIC, 1, PRIMARY, later)).isEqualTo(2);
    }

    @Test
    void shouldReadFromThePrimaryOfATopicWithoutReplicas() {
        TargetKey other = TargetKey.of(new byte[] {1, 4, 1, 0, 0, 0, 1, 4, 9, 0, 0, 0});

        assertThat(cache().readNode(RACK, other, 0, PRIMARY, NOW)).isEqualTo(PRIMARY);
    }

    @Test
    void shouldPreferLocalAndUnknownPrimariesWhenBalancing() {
        Map<Long, Boolean> known = Map.of(0L, true, 1L, false, 3L, true);
        RackCache.InRack placed = known::get;

        assertThat(RackCache.preferredPartitions(5, placed))
                .isEqualTo(new RackCache.Preferred(List.of(0L, 2L, 3L, 4L), false));
        assertThat(RackCache.preferredPartitions(3, Map.of(0L, false, 2L, false)::get))
                .isEqualTo(new RackCache.Preferred(List.of(), false));
        assertThat(RackCache.preferredPartitions(2, partition -> partition == 1))
                .isEqualTo(new RackCache.Preferred(List.of(1L), true));
        assertThat(RackCache.preferredPartitions(0, partition -> true))
                .isEqualTo(new RackCache.Preferred(List.of(), true));
    }

    /** A choice that is still fresh asks the router for no primary. */
    @Test
    void shouldKeepABalancedChoiceOfKnownPrimariesForItsTtl() {
        RackCache cache = cache();
        int[] primaries = {1, 0};
        AtomicInteger lookups = new AtomicInteger();
        LongFunction<int[]> primariesOf = count -> {
            lookups.incrementAndGet();
            return primaries;
        };

        assertThat(cache.balancedPartitions(RACK, TOPIC, 2, NOW, primariesOf)).containsExactly(0L);
        primaries[1] = 2;
        assertThat(cache.balancedPartitions(RACK, TOPIC, 2, NOW + 1, primariesOf))
                .containsExactly(0L);
        assertThat(lookups).hasValue(1);
        assertThat(cache.balancedPartitions(RACK, TOPIC, 2, NOW + RackCache.BALANCED_PARTITIONS_TTL_NANOS, primariesOf))
                .containsExactly(0L, 1L);
        assertThat(lookups).hasValue(2);
    }

    @Test
    void shouldChooseAgainOnEveryPickWhileAPrimaryIsUnknown() {
        RackCache cache = cache();
        int[] primaries = {1, -1};

        assertThat(cache.balancedPartitions(RACK, TOPIC, 2, NOW, count -> primaries))
                .containsExactly(0L, 1L);
        primaries[1] = 0;
        assertThat(cache.balancedPartitions(RACK, TOPIC, 2, NOW, count -> primaries))
                .containsExactly(0L);
    }

    @Test
    void shouldHandEachLookupToOneCallerPerTtl() {
        RackCache cache = new RackCache();

        assertThat(cache.claimNodes(NOW)).isTrue();
        assertThat(cache.claimNodes(NOW)).isFalse();
        assertThat(cache.claimNodes(NOW + RackCache.RACKS_TTL_NANOS)).isTrue();
        assertThat(cache.claimTopic(TOPIC, NOW)).isTrue();
        assertThat(cache.claimTopic(TOPIC, NOW)).isFalse();
    }

    @Test
    void shouldDropTheOldestTopicOnceTheCacheHoldsItsMost() {
        RackCache cache = new RackCache();
        assertThat(cache.claimTopic(TOPIC, NOW)).isTrue();

        for (int stream = 0; stream < MAX_TOPICS; stream++) {
            cache.claimTopic(
                    TargetKey.of(new byte[] {1, 4, (byte) stream, (byte) (stream >> 8), 0, 0, 1, 4, 3, 0, 0, 0}), NOW);
        }

        assertThat(RackCache.RACK_CACHE_TOPICS_MAX).isEqualTo(MAX_TOPICS);
        assertThat(cache.claimTopic(TOPIC, NOW)).isTrue();
    }

    @Test
    void shouldKeepTheRacksOfAFailedLookupAndRetryItAfterASecond() {
        RackCache cache = cache();
        assertThat(cache.claimNodes(NOW)).isTrue();
        assertThat(cache.claimTopic(TOPIC, NOW)).isTrue();

        cache.retryNodes(NOW);
        cache.retryTopic(TOPIC, NOW);

        assertThat(cache.readNode(RACK, TOPIC, 0, PRIMARY, NOW)).isEqualTo(1);
        assertThat(cache.claimNodes(NOW + RackCache.RACKS_RETRY_NANOS - 1)).isFalse();
        assertThat(cache.claimTopic(TOPIC, NOW + RackCache.RACKS_RETRY_NANOS - 1))
                .isFalse();
        assertThat(cache.claimNodes(NOW + RackCache.RACKS_RETRY_NANOS)).isTrue();
        assertThat(cache.claimTopic(TOPIC, NOW + RackCache.RACKS_RETRY_NANOS)).isTrue();
    }

    @Test
    void shouldKnowWhetherANodeSitsInARack() {
        RackCache cache = cache();

        assertThat(cache.hasRack(RACK)).isTrue();
        assertThat(cache.hasRack("zone-d")).isFalse();
        assertThat(new RackCache().hasRack(RACK)).isFalse();
    }

    @Test
    void shouldPickTheReadNodeOfEachPartitionAsASingleReadDoes() {
        RackCache cache = cache();
        cache.pauseNode(2, NOW);
        List<Long> partitions = List.of(0L, 1L, 2L, 3L);

        assertThat(cache.readNodes(RACK, TOPIC, partitions, new int[] {PRIMARY, -1, 1, PRIMARY}, NOW))
                .containsExactly(1, -1, 1, 1);
    }

    @Test
    void shouldMoveTheDestinationsGenerationOnlyWhenARefreshChangesTheRacksOrTheInSyncReplicas() {
        RackCache cache = cache();
        TargetKey other = TargetKey.of(new byte[] {1, 4, 1, 0, 0, 0, 1, 4, 9, 0, 0, 0});
        long first = cache.destinationsGeneration(TOPIC);
        List<Integer> everyNode = List.of(0, 1, 2, 3);

        cache.setNodes(Map.of(0, "zone-b", 1, RACK, 2, RACK, 3, "zone-c"));
        cache.setTopic(TOPIC, Map.of(0L, everyNode, 1L, everyNode, 2L, everyNode, 3L, everyNode));
        assertThat(cache.destinationsGeneration(TOPIC)).isEqualTo(first);

        cache.setTopic(TOPIC, Map.of(0L, everyNode, 1L, List.of(0, 3), 2L, everyNode, 3L, everyNode));
        long lostReplica = cache.destinationsGeneration(TOPIC);
        assertThat(lostReplica).isNotEqualTo(first);
        long otherTopic = cache.destinationsGeneration(other);

        cache.setNodes(Map.of(0, "zone-b", 1, RACK, 2, "zone-c", 3, "zone-c"));
        assertThat(cache.destinationsGeneration(TOPIC)).isNotEqualTo(lostReplica);
        assertThat(cache.destinationsGeneration(other)).isNotEqualTo(otherTopic);
    }

    /**
     * Partition 1 has no in-sync replica in the rack, so it reads from its primary while partitions 0 and 2 read on
     * node 1. A fetch of all three no longer reads on one node, which moves the generation.
     */
    @Test
    void shouldMoveTheDestinationsGenerationWhenTheTargetsOfAFetchReadOnDifferentNodes() {
        RackCache cache = cache();
        List<Integer> everyNode = List.of(0, 1, 2, 3);
        cache.setTopic(TOPIC, Map.of(0L, everyNode, 1L, List.of(0, 3), 2L, everyNode));
        long before = cache.destinationsGeneration(TOPIC);

        assertThat(cache.sharedReader(RACK, TOPIC, List.of(0L, 2L), new int[] {PRIMARY, PRIMARY}, NOW))
                .isEqualTo(1);
        assertThat(cache.sharedReader(RACK, TOPIC, List.of(1L), new int[] {PRIMARY}, NOW))
                .isEqualTo(-1);
        assertThat(cache.sharedReader(RACK, TOPIC, List.of(0L, 1L), new int[] {PRIMARY, -1}, NOW))
                .isEqualTo(-1);
        assertThat(cache.destinationsGeneration(TOPIC)).isEqualTo(before);

        assertThat(cache.sharedReader(RACK, TOPIC, List.of(0L, 1L, 2L), new int[] {PRIMARY, PRIMARY, PRIMARY}, NOW))
                .isEqualTo(-1);
        assertThat(cache.destinationsGeneration(TOPIC)).isNotEqualTo(before);
    }

    @Test
    void shouldMapEachNodeOfANodeRacksReplyToItsRack() {
        assertThat(RackCache.readNodeRacks(nodeRacks(0, "zone-b", 1, "zone-a", 2, "")))
                .isEqualTo(Map.of(0, "zone-b", 1, "zone-a", 2, ""));
        assertThat(RackCache.readNodeRacks(Unpooled.buffer().writeByte(0))).isEmpty();
    }

    @Test
    void shouldRefuseAMalformedNodeRacksReply() {
        ByteBuf trailing = nodeRacks(0, "zone-b").writeByte(0);

        assertThatThrownBy(() -> RackCache.readNodeRacks(nodeRacks(1, "zone-a", 0, "zone-b")))
                .isInstanceOf(IggyMalformedResponseException.class);
        assertThatThrownBy(() -> RackCache.readNodeRacks(trailing)).isInstanceOf(IggyMalformedResponseException.class);
        assertThatThrownBy(() -> RackCache.readNodeRacks(
                        Unpooled.buffer().writeByte(1).writeByte(0).writeByte(3)))
                .isInstanceOf(IggyMalformedResponseException.class);
        assertThatThrownBy(() -> RackCache.readNodeRacks(Unpooled.EMPTY_BUFFER))
                .isInstanceOf(IggyMalformedResponseException.class);
    }

    /** A GetNodeRacks reply of the node and rack pairs in {@code nodes}, in their order. */
    static ByteBuf nodeRacks(Object... nodes) {
        ByteBuf reply = Unpooled.buffer().writeByte(nodes.length / 2);
        for (int index = 0; index < nodes.length; index += 2) {
            byte[] rack = ((String) nodes[index + 1]).getBytes(StandardCharsets.UTF_8);
            reply.writeByte((Integer) nodes[index]).writeByte(rack.length).writeBytes(rack);
        }
        return reply;
    }
}
