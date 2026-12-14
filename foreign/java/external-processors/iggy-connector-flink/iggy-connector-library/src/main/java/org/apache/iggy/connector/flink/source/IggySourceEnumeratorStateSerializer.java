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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * Serializer for {@link IggySourceEnumeratorState}.
 *
 * <p>Version 1 kept every discovered split as assigned, so its splits are read as assigned ones. Versions 1 and 2
 * retired no splits. Each version holds its splits in the version of the split serializer of the same number.
 */
public class IggySourceEnumeratorStateSerializer implements SimpleVersionedSerializer<IggySourceEnumeratorState> {

    private static final int VERSION_1 = 1;
    private static final int VERSION_2 = 2;
    private static final int VERSION_3 = 3;
    private static final int VERSION_4 = 4;
    private static final int VERSION_5 = 5;
    private static final int VERSION = VERSION_5;

    private final IggySourceSplitSerializer splitSerializer = new IggySourceSplitSerializer();

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(IggySourceEnumeratorState state) throws IOException {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(bytes)) {
            writeSplits(out, state.getPendingSplits());
            writeSplits(out, state.getAssignedSplits());
            out.writeInt(state.getRetiredSplitIds().size());
            for (String splitId : state.getRetiredSplitIds()) {
                out.writeUTF(splitId);
            }
            out.flush();
            return bytes.toByteArray();
        }
    }

    @Override
    public IggySourceEnumeratorState deserialize(int version, byte[] serialized) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(serialized))) {
            return switch (version) {
                case VERSION_1 -> readVersion1(in);
                case VERSION_2 -> {
                    List<IggySourceSplit> pending = readSplits(in, IggySourceSplitSerializer.VERSION_2);
                    List<IggySourceSplit> assigned = readSplits(in, IggySourceSplitSerializer.VERSION_2);
                    yield new IggySourceEnumeratorState(pending, assigned);
                }
                case VERSION_3 -> readWithRetired(in, IggySourceSplitSerializer.VERSION_3);
                case VERSION_4 -> readWithRetired(in, IggySourceSplitSerializer.VERSION_4);
                case VERSION_5 -> readWithRetired(in, IggySourceSplitSerializer.VERSION_5);
                default -> throw new IOException("Unsupported version: " + version);
            };
        }
    }

    private IggySourceEnumeratorState readWithRetired(DataInputStream in, int splitVersion) throws IOException {
        List<IggySourceSplit> pending = readSplits(in, splitVersion);
        List<IggySourceSplit> assigned = readSplits(in, splitVersion);
        int retiredCount = in.readInt();
        List<String> retired = new ArrayList<>(retiredCount);
        for (int i = 0; i < retiredCount; i++) {
            retired.add(in.readUTF());
        }
        return new IggySourceEnumeratorState(pending, assigned, retired);
    }

    private IggySourceEnumeratorState readVersion1(DataInputStream in) throws IOException {
        List<IggySourceSplit> assigned = readSplits(in, IggySourceSplitSerializer.VERSION_1);
        int partitionsCount = in.readInt();
        in.skipNBytes((long) partitionsCount * Integer.BYTES);
        return new IggySourceEnumeratorState(List.of(), assigned);
    }

    private void writeSplits(DataOutputStream out, Collection<IggySourceSplit> splits) throws IOException {
        out.writeInt(splits.size());
        for (IggySourceSplit split : splits) {
            byte[] encoded = splitSerializer.serialize(split);
            out.writeInt(encoded.length);
            out.write(encoded);
        }
    }

    private List<IggySourceSplit> readSplits(DataInputStream in, int splitVersion) throws IOException {
        int count = in.readInt();
        List<IggySourceSplit> splits = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            byte[] encoded = new byte[in.readInt()];
            in.readFully(encoded);
            splits.add(splitSerializer.deserialize(splitVersion, encoded));
        }
        return splits;
    }
}
