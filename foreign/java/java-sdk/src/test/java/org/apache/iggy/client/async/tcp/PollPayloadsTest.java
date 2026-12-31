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
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PollPayloadsTest {
    private static final byte[] TOPIC = {2, 1, 's', 2, 1, 't'};
    private final PollRouter router = new PollRouter(
            () -> {
                throw new AssertionError("an invalid target should fail before a route lookup");
            },
            null);

    @Test
    void shouldMakeTheImplicitPartitionExplicitForAnIndividualPollOrOffsetRead() {
        for (CommandCode command : List.of(
                CommandCode.Messages.POLL, CommandCode.Messages.POLL_DEFERRED, CommandCode.ConsumerOffset.GET)) {
            ByteBuf body = target(1);
            try {
                byte[] query = PollPayloads.partitionQuery(command.getValue(), body);
                assertThat(query).containsExactly(2, 1, 's', 2, 1, 't', 0, 0, 0, 0);
                assertThat(body.readerIndex()).isZero();
                assertThat(body.getByte(body.writerIndex() - 5)).isOne();
                assertThat(body.getIntLE(body.writerIndex() - 4)).isZero();
            } finally {
                body.release();
            }
        }
    }

    @Test
    void shouldRejectMissingPartitionForAGroupPollOrOffsetMutationAndReleaseTheRequest() {
        for (CommandCode command : List.of(
                CommandCode.Messages.POLL, CommandCode.Messages.POLL_DEFERRED,
                CommandCode.ConsumerOffset.STORE, CommandCode.ConsumerOffset.DELETE)) {
            ByteBuf body = target(2);
            var result = router.partitionRequest(
                    command.getValue(),
                    body,
                    Optional.empty(),
                    Long.MAX_VALUE,
                    new AsyncTcpConnection.TransientFailoverState());
            assertThatThrownBy(result::join).hasCauseInstanceOf(IggyInvalidArgumentException.class);
            assertThat(body.refCnt()).isZero();
        }
    }

    @ParameterizedTest
    @CsvSource({"1,3", "2,0", "3,4"})
    void shouldRejectInvalidIdentifiersBeforeRouting(int kind, int size) {
        ByteBuf body = Unpooled.buffer()
                .writeByte(1)
                .writeByte(kind)
                .writeByte(size)
                .writeZero(size)
                .writeBytes(TOPIC)
                .writeByte(1)
                .writeIntLE(0);
        try {
            assertThatThrownBy(() -> PollPayloads.partitionQuery(CommandCode.Messages.POLL.getValue(), body))
                    .isInstanceOf(IggyInvalidArgumentException.class)
                    .hasMessageContaining("identifier");
        } finally {
            body.release();
        }
    }

    @Test
    void shouldRejectAndReleaseTruncatedPollAndFetchTargets() {
        ByteBuf poll = target(1);
        poll.writerIndex(poll.writerIndex() - 1);
        var state = new AsyncTcpConnection.TransientFailoverState();
        var result = router.partitionRequest(
                CommandCode.Messages.POLL.getValue(), poll, Optional.empty(), Long.MAX_VALUE, state);
        assertThatThrownBy(result::join).hasCauseInstanceOf(IggyInvalidArgumentException.class);
        assertThat(poll.refCnt()).isZero();

        ByteBuf fetch = Unpooled.buffer(1).writeByte(1);
        var fetched = router.fetchRequest(fetch, TOPIC, 0, Long.MAX_VALUE, state, null);
        assertThatThrownBy(fetched::join).hasCauseInstanceOf(IndexOutOfBoundsException.class);
        assertThat(fetch.refCnt()).isZero();
    }

    private static ByteBuf target(int consumerKind) {
        return Unpooled.buffer()
                .writeByte(consumerKind)
                .writeByte(1)
                .writeByte(4)
                .writeIntLE(42)
                .writeBytes(TOPIC)
                .writeByte(0)
                .writeIntLE(99);
    }
}
