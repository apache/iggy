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

package org.apache.iggy.connector.pinot.consumer;

import org.apache.iggy.client.async.MessagesClient;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientBuilder;
import org.apache.iggy.connector.pinot.config.IggyStreamConfig;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.math.BigInteger;
import java.util.List;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

class IggyPartitionGroupConsumerTest {
    @Test
    void nullOffsetResumesAfterLastReturnedRecordAndSurvivesEmptyPoll() {
        var config = mock(IggyStreamConfig.class);
        when(config.getStreamId()).thenReturn("analytics");
        when(config.getTopicId()).thenReturn("events");
        when(config.getPollBatchSize()).thenReturn(2);

        var builder = mock(AsyncIggyTcpClientBuilder.class, RETURNS_SELF);
        var client = mock(AsyncIggyTcpClient.class);
        var messages = mock(MessagesClient.class);
        when(builder.buildAndLogin()).thenReturn(completedFuture(client));
        when(client.messages()).thenReturn(messages);
        when(client.close()).thenReturn(completedFuture(null));

        var committed = BigInteger.valueOf(4);
        var first = new PolledMessages(0L, committed, 2L, List.of(message(0), message(1)), PartitionContext.EMPTY);
        var empty = new PolledMessages(0L, committed, 0L, List.of(), PartitionContext.EMPTY);
        var polls = ArgumentCaptor.forClass(PollingStrategy.class);
        when(messages.pollMessages(any(StreamId.class), any(), any(), any(), polls.capture(), eq(2L), eq(false)))
                .thenReturn(completedFuture(first))
                .thenReturn(completedFuture(empty));

        try (var tcp = mockStatic(AsyncIggyTcpClient.class);
                var consumer = new IggyPartitionGroupConsumer("test", config, 0)) {
            tcp.when(AsyncIggyTcpClient::builder).thenReturn(builder);
            var batch = consumer.fetchMessages(new IggyStreamPartitionMsgOffset(0), 1000);
            assertThat(batch.getMessageCount()).isEqualTo(2);
            consumer.fetchMessages(null, 1000);
            consumer.fetchMessages(null, 1000);
        }
        assertThat(polls.getAllValues())
                .containsExactly(
                        PollingStrategy.offset(BigInteger.ZERO),
                        PollingStrategy.offset(BigInteger.TWO),
                        PollingStrategy.offset(BigInteger.TWO));
    }

    private static Message message(long offset) {
        var header = mock(MessageHeader.class);
        when(header.offset()).thenReturn(BigInteger.valueOf(offset));
        when(header.timestamp()).thenReturn(BigInteger.valueOf(1_000_000L));
        return new Message(header, new byte[0], null);
    }
}
