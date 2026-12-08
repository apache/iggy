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

import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.iggy.partition.PartitionContext;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Serializer for {@link IggySourceSplit}.
 *
 * <p>Version 1 splits are read as splits that start at the consumer group's offset: their offset counted the messages
 * polled rather than those emitted, and the reader that wrote them committed every poll to the group. Version 2 splits
 * have no origin, because that version read no shadow topics. Version 3 splits name no cluster, so their offsets are
 * taken as offsets of the log of the cluster that reads them. Version 4 splits record no partition context, so a poll
 * of their offset is not fenced against a partition that was recreated since.
 */
public class IggySourceSplitSerializer implements SimpleVersionedSerializer<IggySourceSplit> {

    static final int VERSION_1 = 1;
    static final int VERSION_2 = 2;
    static final int VERSION_3 = 3;
    static final int VERSION_4 = 4;
    static final int VERSION_5 = 5;
    private static final int VERSION = VERSION_5;

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(IggySourceSplit split) throws IOException {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(bytes)) {
            writeString(out, split.getStreamId());
            writeString(out, split.getTopicId());
            out.writeInt(split.getPartitionId());
            OptionalLong nextOffset = split.getNextOffset();
            out.writeBoolean(nextOffset.isPresent());
            out.writeLong(nextOffset.orElse(0L));
            Optional<String> origin = split.getOrigin();
            out.writeBoolean(origin.isPresent());
            if (origin.isPresent()) {
                writeString(out, origin.get());
            }
            Optional<String> cluster = split.getCluster();
            out.writeBoolean(cluster.isPresent());
            if (cluster.isPresent()) {
                writeString(out, cluster.get());
            }
            Optional<PartitionContext> context = split.getContext();
            out.writeBoolean(context.isPresent());
            if (context.isPresent()) {
                out.writeLong(context.get().incarnation().longValue());
                out.writeLong(context.get().ownerGeneration().longValue());
                out.writeLong(context.get().metadataOp().longValue());
            }
            out.flush();
            return bytes.toByteArray();
        }
    }

    @Override
    public IggySourceSplit deserialize(int version, byte[] serialized) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized))) {
            return switch (version) {
                case VERSION_1 -> readVersion1(in);
                case VERSION_2 -> readVersion2(in);
                case VERSION_3 -> readVersion3(in);
                case VERSION_4 -> readVersion4(in);
                case VERSION_5 -> {
                    IggySourceSplit split = readVersion4(in);
                    yield in.readBoolean()
                            ? split.withContext(new PartitionContext(
                                    unsigned(in.readLong()), unsigned(in.readLong()), unsigned(in.readLong())))
                            : split;
                }
                default -> throw new IOException("Unsupported version: " + version);
            };
        }
    }

    private static IggySourceSplit readVersion1(DataInputStream in) throws IOException {
        String streamId = readString(in);
        String topicId = readString(in);
        int partitionId = in.readInt();
        in.readLong();
        in.readLong();
        return IggySourceSplit.fromGroupOffset(streamId, topicId, partitionId);
    }

    private static IggySourceSplit readVersion2(DataInputStream in) throws IOException {
        String streamId = readString(in);
        String topicId = readString(in);
        int partitionId = in.readInt();
        boolean hasOffset = in.readBoolean();
        long nextOffset = in.readLong();
        return hasOffset
                ? IggySourceSplit.atOffset(streamId, topicId, partitionId, nextOffset)
                : IggySourceSplit.fromGroupOffset(streamId, topicId, partitionId);
    }

    private static IggySourceSplit readVersion3(DataInputStream in) throws IOException {
        IggySourceSplit split = readVersion2(in);
        return in.readBoolean() ? split.withOrigin(readString(in)) : split;
    }

    private static IggySourceSplit readVersion4(DataInputStream in) throws IOException {
        IggySourceSplit split = readVersion3(in);
        return in.readBoolean() ? split.withCluster(readString(in)) : split;
    }

    private static BigInteger unsigned(long value) {
        return new BigInteger(Long.toUnsignedString(value));
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(encoded.length);
        out.write(encoded);
    }

    private static String readString(DataInputStream in) throws IOException {
        byte[] encoded = new byte[in.readInt()];
        in.readFully(encoded);
        return new String(encoded, StandardCharsets.UTF_8);
    }
}
