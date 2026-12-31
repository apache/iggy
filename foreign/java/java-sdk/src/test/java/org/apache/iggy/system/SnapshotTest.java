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

package org.apache.iggy.system;

import org.apache.iggy.exception.IggyMalformedResponseException;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.HashSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SnapshotTest {

    @Test
    void shouldCopyOnlyTheReadableBytesBeforeTheBufferIsReused() {
        var buffer = ByteBuffer.allocateDirect(4).put(new byte[] {0, 1, 2, 3});
        buffer.position(1).limit(3);

        var snapshot = new Snapshot(buffer);
        assertThat(buffer.position()).isEqualTo(1);
        buffer.put(1, (byte) 0);

        assertThat(snapshot.data()).containsExactly(1, 2);
    }

    @Test
    void shouldRejectAnArchiveShorterThanItsDeclaredLength() {
        var body = new ByteArrayInputStream(new byte[] {1, 2});

        assertThatThrownBy(() -> new Snapshot(body, 3, 3))
                .isInstanceOf(IggyMalformedResponseException.class)
                .hasMessageContaining("shorter than its declared length");
    }

    @Test
    void shouldKeepItsValueWhenCallerChangesArchiveBytes() {
        byte[] data = {1, 2, 3};
        var snapshot = new Snapshot(data);
        var snapshots = new HashSet<Snapshot>();
        snapshots.add(snapshot);

        data[0] = 4;
        byte[] returnedData = snapshot.data();
        returnedData[1] = 5;

        assertThat(snapshot.data()).containsExactly(1, 2, 3);
        assertThat(snapshots.contains(snapshot)).isTrue();
    }

    @Test
    void shouldCompareSnapshotsByArchiveBytes() {
        var snapshot = new Snapshot(new byte[] {'P', 'K', 3, 4});
        var same = new Snapshot(new byte[] {'P', 'K', 3, 4});

        assertThat(snapshot).isEqualTo(same).hasSameHashCodeAs(same);
        assertThat(snapshot).isNotEqualTo(new Snapshot(new byte[] {'P', 'K'}));
        assertThat(snapshot).isNotEqualTo(new Object());
        assertThat(snapshot).hasToString("Snapshot[4 bytes]");
    }

    @Test
    void shouldWriteTheArchiveWithoutExposingItsBytesToTheOutputStream() throws IOException {
        byte[] bytes = {1, 2, 3};
        var snapshot = new Snapshot(bytes);
        var output = new ByteArrayOutputStream() {
            @Override
            public void write(byte[] buffer, int offset, int length) {
                super.write(buffer, offset, length);
                buffer[offset] = 0;
            }
        };

        snapshot.writeTo(output);

        assertThat(output.toByteArray()).isEqualTo(bytes);
        assertThat(snapshot.data()).isEqualTo(bytes);
    }

    @Test
    void shouldPropagateArchiveWriteFailures() throws IOException {
        var snapshot = new Snapshot(new byte[] {1});
        var closed = OutputStream.nullOutputStream();
        closed.close();

        assertThatThrownBy(() -> snapshot.writeTo(closed)).isInstanceOf(IOException.class);
    }
}
