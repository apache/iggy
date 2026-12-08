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

package org.apache.iggy.connector.flink.sink;

import org.apache.iggy.connector.flink.source.FakeIggy;
import org.apache.iggy.connector.serialization.SerializationSchema;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class IggySinkWriterTest {

    @Test
    void aBalancedWriterNeverAsksForAPartitionKey() throws Exception {
        FakeIggy iggy = new FakeIggy();
        iggy.createTopic("orders", "payments", 1);
        IggySinkWriter<String> writer = new IggySinkWriter<>(
                iggy.blockingClient(),
                "orders",
                "payments",
                new KeyFailingSchema(),
                10,
                Duration.ofHours(1),
                IggySinkWriter.PartitioningStrategy.BALANCED);

        writer.write("card", null);
        writer.close();

        assertThat(iggy.messages("orders", "payments", 0)).containsExactly("card");
    }

    /** Encodes a string as UTF-8 and fails whenever it is asked for a partition key. */
    private static final class KeyFailingSchema implements SerializationSchema<String> {

        @Override
        public byte[] serialize(String element) {
            return element.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Optional<Integer> extractPartitionKey(String element) {
            throw new IllegalStateException("no partition key for " + element);
        }
    }
}
