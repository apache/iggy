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
import io.netty.channel.IoEventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import org.apache.iggy.client.async.tcp.PollRouterTest.Coordinator;
import org.apache.iggy.client.async.tcp.PollRouterTest.ManualTimers;
import org.apache.iggy.client.async.tcp.PollRouterTest.Primary;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.serde.BytesSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** The cached primaries that a client in a rack reads, and how long a balanced send trusts one. */
class RoutePrimaryAgeTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    // Between the first replies of two partitions and the second reply of one of them.
    private static final Duration RENEWAL_GAP = Duration.ofMillis(600);
    private static final StreamId STREAM = StreamId.of(1L);
    private static final TopicId TOPIC = TopicId.of(1L);

    /**
     * A balanced send trusts a cached primary while its route was looked up, or answered a request of its own
     * partition, within the age. A reply for another partition of the same node renews nothing.
     */
    @Test
    void shouldAgeACachedPrimaryFromTheLastReplyOfItsOwnPartition() throws Exception {
        IoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        ManualTimers timers = new ManualTimers();
        Coordinator coordinator = new Coordinator(group, timers);
        Primary primary = new Primary(group);
        primary.holdAfterFirst = false;
        PollRouter router = new PollRouter(() -> coordinator, endpoint -> primary);
        byte[] topic = topic();
        try {
            long start = System.nanoTime();
            send(coordinator, router, 0);
            send(coordinator, router, 1);
            Thread.sleep(RENEWAL_GAP.toMillis());
            send(coordinator, router, 0);
            long later = start + RackCache.RACKS_TTL_NANOS + RENEWAL_GAP.toNanos() / 2;

            int primaryId = router.confirmedPrimary(topic, 1, RackCache.RACKS_TTL_NANOS, System.nanoTime());
            assertThat(primaryId).isNotNegative();
            assertThat(router.confirmedPrimary(topic, 0, RackCache.RACKS_TTL_NANOS, later))
                    .isEqualTo(primaryId);
            assertThat(router.confirmedPrimary(topic, 1, RackCache.RACKS_TTL_NANOS, later))
                    .isEqualTo(-1);
            assertThat(router.confirmedPrimary(topic, 2, RackCache.RACKS_TTL_NANOS, System.nanoTime()))
                    .isEqualTo(-1);
            assertThat(router.cachedPrimaries(topic, List.of(1L, 2L, 0L))).containsExactly(primaryId, -1, primaryId);
        } finally {
            PollRouterTest.shutdown(router, timers, group);
        }
    }

    private static void send(Coordinator coordinator, PollRouter router, long partition) throws Exception {
        new MessagesTcpClient(() -> coordinator, new ClientRoutingState(), router)
                .sendMessages(STREAM, TOPIC, Partitioning.partitionId(partition), List.of(Message.of("message")))
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** The encoded stream and topic that {@link #send} names. */
    private static byte[] topic() {
        ByteBuf topic = BytesSerializer.toBytes(STREAM);
        ByteBuf topicId = BytesSerializer.toBytes(TOPIC);
        try {
            topic.writeBytes(topicId);
        } finally {
            topicId.release();
        }
        return PollRouter.takeBytes(topic);
    }
}
