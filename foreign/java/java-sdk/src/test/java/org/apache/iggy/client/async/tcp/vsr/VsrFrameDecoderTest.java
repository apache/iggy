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

package org.apache.iggy.client.async.tcp.vsr;

import io.netty.buffer.AbstractByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.DecoderException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VsrFrameDecoderTest {

    private final EmbeddedChannel channel = new EmbeddedChannel(new VsrFrameDecoder());

    @AfterEach
    void tearDown() {
        try {
            channel.finishAndReleaseAll();
        } catch (DecoderException ignored) {
            // The desync test leaves the failed decoder in the pipeline and
            // closing the channel replays its exception.
        }
    }

    @Test
    void shouldWaitForMoreBytesOnPartialHeader() {
        ByteBuf partial = Unpooled.buffer();
        partial.writeZero(100);
        channel.writeInbound(partial);

        assertThat((Object) channel.readInbound()).isNull();
    }

    @Test
    void shouldEmitOneFrameFromSplitReads() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeZero(VsrHeaders.HEADER_SIZE);
        frame.setIntLE(VsrHeaders.SIZE_OFFSET, VsrHeaders.HEADER_SIZE + 8);
        frame.writeLongLE(123456789L);

        channel.writeInbound(frame.retainedSlice(0, 200));
        assertThat((Object) channel.readInbound()).isNull();
        channel.writeInbound(frame.retainedSlice(200, frame.readableBytes() - 200));
        frame.release();

        ByteBuf decoded = channel.readInbound();
        try {
            assertThat(decoded.readableBytes()).isEqualTo(VsrHeaders.HEADER_SIZE + 8);
            assertThat(decoded.getLongLE(VsrHeaders.HEADER_SIZE)).isEqualTo(123456789L);
        } finally {
            decoded.release();
        }
    }

    @Test
    void shouldFailConnectionOnInvalidSizeField() {
        ByteBuf frame = Unpooled.buffer();
        frame.writeZero(VsrHeaders.HEADER_SIZE);
        frame.setIntLE(VsrHeaders.SIZE_OFFSET, 8);

        assertThatThrownBy(() -> channel.writeInbound(frame)).isInstanceOf(DecoderException.class);
    }

    @Test
    void shouldWaitForLargeFrameWhenConfiguredLimitAllowsIt() {
        int declaredSize = VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE + 1;
        EmbeddedChannel largeFrameChannel = new EmbeddedChannel(new VsrFrameDecoder(declaredSize));
        ByteBuf header = Unpooled.buffer(VsrHeaders.HEADER_SIZE);
        header.writeZero(VsrHeaders.HEADER_SIZE);
        header.setIntLE(VsrHeaders.SIZE_OFFSET, declaredSize);
        try {
            largeFrameChannel.writeInbound(header);

            assertThat((Object) largeFrameChannel.readInbound()).isNull();
        } finally {
            largeFrameChannel.finishAndReleaseAll();
        }
    }

    @Test
    void shouldRejectFrameAboveConfiguredLimit() {
        int configuredLimit = VsrHeaders.HEADER_SIZE + 1;
        EmbeddedChannel smallFrameChannel = new EmbeddedChannel(new VsrFrameDecoder(configuredLimit));
        ByteBuf header = Unpooled.buffer(VsrHeaders.HEADER_SIZE);
        header.writeZero(VsrHeaders.HEADER_SIZE);
        header.setIntLE(VsrHeaders.SIZE_OFFSET, configuredLimit + 1);
        try {
            assertThatThrownBy(() -> smallFrameChannel.writeInbound(header)).isInstanceOf(DecoderException.class);
        } finally {
            try {
                smallFrameChannel.finishAndReleaseAll();
            } catch (DecoderException ignored) {
                // Closing a failed decoder can replay its exception.
            }
        }
    }

    @Test
    void shouldApplyEachRequestsLimitIndependentlyOnASharedConnection() {
        long limitedRequest = 1L;
        long ordinaryRequest = 2L;
        int limit = VsrHeaders.HEADER_SIZE + 40;
        EmbeddedChannel shared = new EmbeddedChannel(new VsrFrameDecoder(
                VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE,
                request -> request == limitedRequest ? limit : VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE));
        try {
            ByteBuf ordinary = Unpooled.buffer(limit + 1);
            ordinary.writeZero(limit + 1);
            ordinary.setIntLE(VsrHeaders.SIZE_OFFSET, limit + 1);
            ordinary.setLongLE(VsrHeaders.REPLY_REQUEST_OFFSET, ordinaryRequest);
            assertThat(shared.writeInbound(ordinary)).isTrue();
            ByteBuf decoded = shared.readInbound();
            assertThat(decoded.readableBytes()).isEqualTo(limit + 1);
            decoded.release();

            ByteBuf header = Unpooled.buffer(VsrHeaders.HEADER_SIZE);
            header.writeZero(VsrHeaders.HEADER_SIZE);
            header.setIntLE(VsrHeaders.SIZE_OFFSET, limit + 1);
            header.setLongLE(VsrHeaders.REPLY_REQUEST_OFFSET, limitedRequest);
            assertThatThrownBy(() -> shared.writeInbound(header)).isInstanceOf(DecoderException.class);
        } finally {
            try {
                shared.finishAndReleaseAll();
            } catch (DecoderException ignored) {
                // Closing a failed decoder can replay its exception.
            }
        }
    }

    @Test
    void shouldFollowALimitTightenedForOneExchange() {
        int tightened = VsrHeaders.HEADER_SIZE + 16;
        AtomicInteger limit = new AtomicInteger(VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE);
        EmbeddedChannel tightenedChannel = new EmbeddedChannel(
                new VsrFrameDecoder(VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE, request -> limit.get()));
        try {
            limit.set(tightened);
            ByteBuf oversized = Unpooled.buffer(VsrHeaders.HEADER_SIZE);
            oversized.writeZero(VsrHeaders.HEADER_SIZE);
            oversized.setIntLE(VsrHeaders.SIZE_OFFSET, tightened + 1);

            assertThatThrownBy(() -> tightenedChannel.writeInbound(oversized)).isInstanceOf(DecoderException.class);
        } finally {
            try {
                tightenedChannel.finishAndReleaseAll();
            } catch (DecoderException ignored) {
                // Closing a failed decoder can replay its exception.
            }
        }
    }

    @Test
    void shouldAcceptAFrameInsideTheTightenedLimitBeforeAccumulatingIt() {
        int tightened = VsrHeaders.HEADER_SIZE + 16;
        AtomicInteger limit = new AtomicInteger(tightened);
        EmbeddedChannel tightenedChannel = new EmbeddedChannel(
                new VsrFrameDecoder(VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE, request -> limit.get()));
        try {
            ByteBuf frame = Unpooled.buffer(tightened);
            frame.writeZero(tightened);
            frame.setIntLE(VsrHeaders.SIZE_OFFSET, tightened);

            assertThat(tightenedChannel.writeInbound(frame)).isTrue();
            ByteBuf decoded = tightenedChannel.readInbound();
            assertThat(decoded.readableBytes()).isEqualTo(tightened);
            decoded.release();
        } finally {
            tightenedChannel.finishAndReleaseAll();
        }
    }

    @Test
    void shouldAccumulateLargeMultiChunkFrameAndFollowingFrameWithoutRepeatedLimitChecks() {
        int largeSize = 200 * 1024;
        int smallSize = VsrHeaders.HEADER_SIZE + 16;
        AtomicInteger limitCalls = new AtomicInteger();
        EmbeddedChannel chunked =
                new EmbeddedChannel(new VsrFrameDecoder(VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE, request -> {
                    limitCalls.incrementAndGet();
                    return VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE;
                }));
        ByteBuf wire = Unpooled.buffer(largeSize + smallSize);
        wire.writeZero(largeSize);
        wire.setIntLE(VsrHeaders.SIZE_OFFSET, largeSize);
        wire.setLongLE(VsrHeaders.REPLY_REQUEST_OFFSET, 7L);
        wire.setLongLE(largeSize - Long.BYTES, 0x1122334455667788L);
        int secondStart = wire.writerIndex();
        wire.writeZero(smallSize);
        wire.setIntLE(secondStart + VsrHeaders.SIZE_OFFSET, smallSize);
        wire.setLongLE(secondStart + VsrHeaders.REPLY_REQUEST_OFFSET, 8L);
        wire.setLongLE(secondStart + VsrHeaders.HEADER_SIZE, 0xCAFEBABEL);
        try {
            int step = 17 * 1024;
            for (int offset = 0; offset < wire.readableBytes(); offset += step) {
                int len = Math.min(step, wire.readableBytes() - offset);
                chunked.writeInbound(wire.retainedSlice(offset, len));
            }
            ByteBuf first = chunked.readInbound();
            ByteBuf second = chunked.readInbound();
            try {
                assertThat(first.readableBytes()).isEqualTo(largeSize);
                assertThat(first.getLongLE(largeSize - Long.BYTES)).isEqualTo(0x1122334455667788L);
                assertThat(second.readableBytes()).isEqualTo(smallSize);
                assertThat(second.getLongLE(VsrHeaders.HEADER_SIZE)).isEqualTo(0xCAFEBABEL);
                assertThat(limitCalls).hasValue(2);
            } finally {
                if (first != null) {
                    first.release();
                }
                if (second != null) {
                    second.release();
                }
            }
        } finally {
            wire.release();
            chunked.finishAndReleaseAll();
        }
    }

    @Test
    void shouldReleaseCumulationAndIncomingBufferWhenCumulationAllocationThrowsOom() {
        EmbeddedChannel oomChannel = new EmbeddedChannel(new VsrFrameDecoder());
        oomChannel.config().setAllocator(new AbstractByteBufAllocator(false) {
            @Override
            public boolean isDirectBufferPooled() {
                return false;
            }

            @Override
            protected ByteBuf newHeapBuffer(int initialCapacity, int maxCapacity) {
                if (initialCapacity >= VsrHeaders.HEADER_SIZE + 4096) {
                    throw new OutOfMemoryError("simulated direct/heap exhaustion");
                }
                return UnpooledByteBufAllocator.DEFAULT.heapBuffer(initialCapacity, maxCapacity);
            }

            @Override
            protected ByteBuf newDirectBuffer(int initialCapacity, int maxCapacity) {
                throw new OutOfMemoryError("simulated direct memory exhaustion");
            }
        });
        ByteBuf firstChunk = Unpooled.buffer(VsrHeaders.HEADER_SIZE, VsrHeaders.HEADER_SIZE);
        firstChunk.writeZero(VsrHeaders.HEADER_SIZE);
        firstChunk.setIntLE(VsrHeaders.SIZE_OFFSET, VsrHeaders.HEADER_SIZE + 4096);
        ByteBuf secondChunk = Unpooled.buffer(64);
        secondChunk.writeZero(64);
        try {
            oomChannel.writeInbound(firstChunk);
            assertThatThrownBy(() -> oomChannel.writeInbound(secondChunk)).isInstanceOf(OutOfMemoryError.class);
            assertThat(firstChunk.refCnt()).isZero();
            assertThat(secondChunk.refCnt()).isZero();
        } finally {
            try {
                oomChannel.finishAndReleaseAll();
            } catch (RuntimeException | Error ignored) {
                // Expected after simulated OOM.
            }
        }
    }
}
