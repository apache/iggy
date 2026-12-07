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

package org.apache.iggy.connector.flink.source;

import org.apache.iggy.connector.serialization.StringDeserializationSchema;
import org.apache.iggy.identifier.ConsumerId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class IggySourceParallelismTest {

    private static final String STREAM = "orders";
    private static final String TOPIC = "payments";
    private static final String GROUP = "flink-job";
    private static final int PARTITIONS = 4;
    private static final int RECORDS_PER_PARTITION = 5;

    private final FakeIggy iggy = new FakeIggy();

    @BeforeEach
    void createTopicAndGroup() {
        iggy.createTopic(STREAM, TOPIC, PARTITIONS);
        iggy.createGroup(STREAM, TOPIC, GROUP);
        for (int partition = 0; partition < PARTITIONS; partition++) {
            iggy.append(STREAM, TOPIC, partition, records(partition, 0, RECORDS_PER_PARTITION));
        }
    }

    /**
     * Flink gives partitions 0 and 1 to the first reader, where the server, which spreads the partitions over the
     * members of a group in turn, would give it partitions 0 and 2.
     */
    @Test
    void twoReadersReadThePartitionsFlinkAssignedAndANewJobResumesFromTheirOffsets() throws Exception {
        RecordingOutput<String> first = new RecordingOutput<>();
        RecordingOutput<String> second = new RecordingOutput<>();
        try (IggySourceReader<String> firstReader = reader(0, 1);
                IggySourceReader<String> secondReader = reader(2, 3)) {
            for (int attempt = 0; attempt < PARTITIONS * RECORDS_PER_PARTITION; attempt++) {
                firstReader.pollNext(first);
                secondReader.pollNext(second);
            }
            firstReader.snapshotState(1L);
            secondReader.snapshotState(1L);
            firstReader.notifyCheckpointComplete(1L);
            secondReader.notifyCheckpointComplete(1L);
        }

        assertThat(first.values()).containsExactlyInAnyOrderElementsOf(recordsOf(0, 1));
        assertThat(second.values()).containsExactlyInAnyOrderElementsOf(recordsOf(2, 3));
        assertThat(iggy.stores())
                .containsExactlyInAnyOrder(
                        "orders/payments/0=4", "orders/payments/1=4", "orders/payments/2=4", "orders/payments/3=4");
        assertThat(iggy.joins()).isEmpty();

        for (int partition = 0; partition < PARTITIONS; partition++) {
            iggy.append(STREAM, TOPIC, partition, records(partition, RECORDS_PER_PARTITION, 1));
        }
        RecordingOutput<String> resumed = new RecordingOutput<>();
        try (IggySourceReader<String> reader = reader(3, 2, 1, 0)) {
            for (int attempt = 0; attempt < PARTITIONS * 2; attempt++) {
                reader.pollNext(resumed);
            }
        }
        assertThat(resumed.values()).containsExactlyInAnyOrder("p0-5", "p1-5", "p2-5", "p3-5");
    }

    private IggySourceReader<String> reader(int... partitions) {
        IggySourceReader<String> reader = new IggySourceReader<>(
                null, iggy.client(), new StringDeserializationSchema(), ConsumerId.of(GROUP), 2L);
        reader.start();
        reader.addSplits(IntStream.of(partitions)
                .mapToObj(partition -> IggySourceSplit.fromGroupOffset(STREAM, TOPIC, partition))
                .toList());
        return reader;
    }

    private static List<String> recordsOf(int... partitions) {
        List<String> all = new ArrayList<>();
        for (int partition : partitions) {
            all.addAll(records(partition, 0, RECORDS_PER_PARTITION));
        }
        return all;
    }

    private static List<String> records(int partition, int from, int count) {
        return IntStream.range(from, from + count)
                .mapToObj(index -> "p" + partition + "-" + index)
                .toList();
    }
}
