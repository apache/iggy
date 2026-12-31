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

package org.apache.iggy.client.blocking.http;

import org.apache.iggy.client.blocking.ConsumerOffsetsClientBaseTest;
import org.apache.iggy.client.blocking.IggyBaseClient;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.List;
import java.util.Optional;

import static org.apache.iggy.TestConstants.STREAM_NAME;
import static org.apache.iggy.TestConstants.TOPIC_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConsumerOffsetsHttpClientTest extends ConsumerOffsetsClientBaseTest {

    @Override
    protected IggyBaseClient getClient() {
        return HttpClientFactory.create(serverHost(), serverHttpPort());
    }

    // HTTP cannot hold the membership of a consumer group, so the server refuses to write the offset of a group.
    // A read of the group offset is allowed, and it must not return the plain consumer that has the same id.
    @Test
    void shouldRefuseToWriteTheOffsetOfAConsumerGroupWithoutTouchingThePlainConsumer() {
        // given
        client.messages()
                .sendMessages(STREAM_NAME, TOPIC_NAME, Partitioning.partitionId(0L), List.of(Message.of("test")));
        var group = Consumer.group(1230L);
        var plainConsumer = new Consumer(Consumer.Kind.Consumer, ConsumerId.of(1230L));
        var offsets = client.consumerOffsets();
        offsets.storeConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), plainConsumer, BigInteger.ZERO);

        // when / then
        assertRefusedAsUnavailable(
                () -> offsets.storeConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), group, BigInteger.ZERO));
        assertRefusedAsUnavailable(() -> offsets.deleteConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), group));
        var groupOffset = offsets.getConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), group);
        var plainOffset = offsets.getConsumerOffset(STREAM_NAME, TOPIC_NAME, Optional.of(0L), plainConsumer);
        assertThat(groupOffset).isEmpty();
        assertThat(plainOffset).map(ConsumerOffsetInfo::storedOffset).contains(BigInteger.ZERO);
    }

    private static void assertRefusedAsUnavailable(ThrowingCallable call) {
        assertThatThrownBy(call)
                .isInstanceOfSatisfying(
                        IggyValidationException.class,
                        refusal -> assertThat(refusal.getErrorCode()).isEqualTo(IggyErrorCode.FEATURE_UNAVAILABLE));
    }
}
