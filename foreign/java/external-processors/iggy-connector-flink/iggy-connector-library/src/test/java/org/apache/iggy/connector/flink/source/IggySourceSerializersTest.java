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

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IggySourceSerializersTest {

    private final IggySourceSplitSerializer splitSerializer = new IggySourceSplitSerializer();
    private final IggySourceEnumeratorStateSerializer stateSerializer = new IggySourceEnumeratorStateSerializer();

    @Test
    void splitWithOffsetSurvivesARoundTrip() throws IOException {
        IggySourceSplit split = IggySourceSplit.atOffset("orders", "payments", 3, 42L);

        assertThat(splitRoundTrip(split)).isEqualTo(split);
    }

    @Test
    void splitAtTheGroupOffsetSurvivesARoundTrip() throws IOException {
        IggySourceSplit split = IggySourceSplit.fromGroupOffset("orders", "payments", 3);

        IggySourceSplit read = splitRoundTrip(split);

        assertThat(read).isEqualTo(split);
        assertThat(read.getNextOffset()).isEmpty();
    }

    @Test
    void version1SplitStartsAtTheGroupOffset() throws IOException {
        byte[] version1 = version1Split("orders", "payments", 3, 10L, 25L);

        IggySourceSplit read = splitSerializer.deserialize(1, version1);

        assertThat(read).isEqualTo(IggySourceSplit.fromGroupOffset("orders", "payments", 3));
    }

    @Test
    void unknownSplitVersionIsRefused() {
        assertThatThrownBy(() -> splitSerializer.deserialize(99, new byte[0]))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("99");
    }

    @Test
    void enumeratorStateSurvivesARoundTrip() throws IOException {
        IggySourceEnumeratorState state = new IggySourceEnumeratorState(
                List.of(IggySourceSplit.atOffset("orders", "payments", 1, 5L)),
                List.of(IggySourceSplit.fromGroupOffset("orders", "payments", 0)));

        IggySourceEnumeratorState read =
                stateSerializer.deserialize(stateSerializer.getVersion(), stateSerializer.serialize(state));

        assertThat(read).isEqualTo(state);
    }

    @Test
    void version1EnumeratorStateKeepsItsSplitsAsAssigned() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        byte[] first = version1Split("orders", "payments", 0, 0L, 4L);
        byte[] second = version1Split("orders", "payments", 1, 0L, 0L);
        out.writeInt(2);
        out.writeInt(first.length);
        out.write(first);
        out.writeInt(second.length);
        out.write(second);
        out.writeInt(2);
        out.writeInt(0);
        out.writeInt(1);
        out.flush();

        IggySourceEnumeratorState read = stateSerializer.deserialize(1, bytes.toByteArray());

        assertThat(read.getPendingSplits()).isEmpty();
        assertThat(read.getAssignedSplits())
                .containsExactly(
                        IggySourceSplit.fromGroupOffset("orders", "payments", 0),
                        IggySourceSplit.fromGroupOffset("orders", "payments", 1));
    }

    private IggySourceSplit splitRoundTrip(IggySourceSplit split) throws IOException {
        return splitSerializer.deserialize(splitSerializer.getVersion(), splitSerializer.serialize(split));
    }

    private static byte[] version1Split(String stream, String topic, int partition, long start, long current)
            throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        byte[] streamBytes = stream.getBytes(StandardCharsets.UTF_8);
        out.writeInt(streamBytes.length);
        out.write(streamBytes);
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        out.writeInt(topicBytes.length);
        out.write(topicBytes);
        out.writeInt(partition);
        out.writeLong(start);
        out.writeLong(current);
        out.flush();
        return bytes.toByteArray();
    }
}
