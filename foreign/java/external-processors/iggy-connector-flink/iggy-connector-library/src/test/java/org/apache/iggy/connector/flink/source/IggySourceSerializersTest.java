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

import org.apache.iggy.partition.PartitionContext;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigInteger;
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
    void shadowSplitKeepsItsOriginThroughARoundTrip() throws IOException {
        IggySourceSplit split = IggySourceSplit.atOffset("__shadow_dc-b_orders", "payments", 0, 9L)
                .withOrigin("dc-b");

        IggySourceSplit read = splitRoundTrip(split);

        assertThat(read).isEqualTo(split);
        assertThat(read.getOrigin()).hasValue("dc-b");
    }

    @Test
    void version2SplitKeepsItsOffsetAndHasNoOrigin() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        writeString(out, "orders");
        writeString(out, "payments");
        out.writeInt(2);
        out.writeBoolean(true);
        out.writeLong(17L);
        out.flush();

        IggySourceSplit read = splitSerializer.deserialize(2, bytes.toByteArray());

        assertThat(read).isEqualTo(IggySourceSplit.atOffset("orders", "payments", 2, 17L));
        assertThat(read.getOrigin()).isEmpty();
    }

    @Test
    void splitKeepsItsClusterThroughARoundTrip() throws IOException {
        IggySourceSplit split = IggySourceSplit.atOffset("__shadow_dc-b_orders", "payments", 0, 9L)
                .withOrigin("dc-b")
                .withCluster("dc-a");

        IggySourceSplit read = splitRoundTrip(split);

        assertThat(read).isEqualTo(split);
        assertThat(read.getCluster()).hasValue("dc-a");
    }

    @Test
    void splitKeepsItsPartitionContextThroughARoundTrip() throws IOException {
        PartitionContext context =
                new PartitionContext(new BigInteger("18446744073709551615"), BigInteger.TWO, BigInteger.valueOf(41L));
        IggySourceSplit split = IggySourceSplit.atOffset("orders", "payments", 0, 9L)
                .withCluster("dc-a")
                .withContext(context);

        IggySourceSplit read = splitRoundTrip(split);

        assertThat(read).isEqualTo(split);
        assertThat(read.getContext()).contains(context);
    }

    @Test
    void version4SplitKeepsItsClusterAndHasNoPartitionContext() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        writeString(out, "orders");
        writeString(out, "payments");
        out.writeInt(1);
        out.writeBoolean(true);
        out.writeLong(17L);
        out.writeBoolean(false);
        out.writeBoolean(true);
        writeString(out, "dc-a");
        out.flush();

        IggySourceSplit read = splitSerializer.deserialize(4, bytes.toByteArray());

        assertThat(read)
                .isEqualTo(
                        IggySourceSplit.atOffset("orders", "payments", 1, 17L).withCluster("dc-a"));
        assertThat(read.getContext()).isEmpty();
    }

    @Test
    void aSplitBackAtTheGroupOffsetDropsItsPartitionContext() {
        IggySourceSplit split = IggySourceSplit.atOffset("orders", "payments", 0, 9L)
                .withContext(new PartitionContext(BigInteger.ONE, BigInteger.ZERO, BigInteger.ZERO));

        assertThat(split.withGroupOffset().getContext()).isEmpty();
    }

    @Test
    void version3SplitKeepsItsOffsetAndOriginAndNamesNoCluster() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        writeString(out, "__shadow_dc-b_orders");
        writeString(out, "payments");
        out.writeInt(1);
        out.writeBoolean(true);
        out.writeLong(17L);
        out.writeBoolean(true);
        writeString(out, "dc-b");
        out.flush();

        IggySourceSplit read = splitSerializer.deserialize(3, bytes.toByteArray());

        assertThat(read)
                .isEqualTo(IggySourceSplit.atOffset("__shadow_dc-b_orders", "payments", 1, 17L)
                        .withOrigin("dc-b"));
        assertThat(read.getCluster()).isEmpty();
    }

    @Test
    void version3EnumeratorStateReadsItsSplitsAsVersion3() throws IOException {
        ByteArrayOutputStream splitBytes = new ByteArrayOutputStream();
        DataOutputStream splitOut = new DataOutputStream(splitBytes);
        writeString(splitOut, "orders");
        writeString(splitOut, "payments");
        splitOut.writeInt(0);
        splitOut.writeBoolean(true);
        splitOut.writeLong(5L);
        splitOut.writeBoolean(false);
        splitOut.flush();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(1);
        out.writeInt(splitBytes.size());
        out.write(splitBytes.toByteArray());
        out.writeInt(0);
        out.writeInt(1);
        out.writeUTF("orders-payments-1");
        out.flush();

        IggySourceEnumeratorState read = stateSerializer.deserialize(3, bytes.toByteArray());

        assertThat(read.getPendingSplits()).containsExactly(IggySourceSplit.atOffset("orders", "payments", 0, 5L));
        assertThat(read.getRetiredSplitIds()).containsExactly("orders-payments-1");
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
    void enumeratorStateKeepsItsRetiredSplitsThroughARoundTrip() throws IOException {
        IggySourceEnumeratorState state = new IggySourceEnumeratorState(
                List.of(),
                List.of(IggySourceSplit.fromGroupOffset("__shadow_dc-c_orders", "payments", 0)
                        .withOrigin("dc-c")),
                List.of("__shadow_dc-b_orders-payments-0", "__shadow_dc-b_orders-payments-1"));

        IggySourceEnumeratorState read =
                stateSerializer.deserialize(stateSerializer.getVersion(), stateSerializer.serialize(state));

        assertThat(read).isEqualTo(state);
    }

    @Test
    void version2EnumeratorStateHasNoRetiredSplits() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeInt(0);
        out.writeInt(1);
        ByteArrayOutputStream splitBytes = new ByteArrayOutputStream();
        DataOutputStream splitOut = new DataOutputStream(splitBytes);
        writeString(splitOut, "orders");
        writeString(splitOut, "payments");
        splitOut.writeInt(0);
        splitOut.writeBoolean(false);
        splitOut.writeLong(0L);
        splitOut.flush();
        out.writeInt(splitBytes.size());
        out.write(splitBytes.toByteArray());
        out.flush();

        IggySourceEnumeratorState read = stateSerializer.deserialize(2, bytes.toByteArray());

        assertThat(read.getAssignedSplits()).containsExactly(IggySourceSplit.fromGroupOffset("orders", "payments", 0));
        assertThat(read.getRetiredSplitIds()).isEmpty();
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

    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(encoded.length);
        out.write(encoded);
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
