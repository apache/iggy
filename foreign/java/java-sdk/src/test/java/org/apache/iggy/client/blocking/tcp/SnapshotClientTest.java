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

package org.apache.iggy.client.blocking.tcp;

import org.apache.iggy.client.async.SystemClient;
import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.exception.IggyOperationNotSupportedException;
import org.apache.iggy.system.Snapshot;
import org.apache.iggy.system.SnapshotCompression;
import org.apache.iggy.system.SystemSnapshotType;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SnapshotClientTest {

    @Test
    void shouldReportUnsupportedSnapshotsForClientsWithoutAnOverride() {
        var blocking = client(org.apache.iggy.client.blocking.SystemClient.class, InvocationHandler::invokeDefault);
        var async = client(SystemClient.class, InvocationHandler::invokeDefault);
        var types = List.of(SystemSnapshotType.Test);

        assertThatThrownBy(() -> blocking.snapshot(SnapshotCompression.Stored, types))
                .isInstanceOf(IggyOperationNotSupportedException.class);
        var result = async.snapshot(SnapshotCompression.Stored, types);
        assertThat(result).isCompletedExceptionally();
        assertThatThrownBy(result::join).hasCauseInstanceOf(IggyOperationNotSupportedException.class);
    }

    @Test
    void shouldCancelTheSnapshotWaitAndRestoreTheInterruptFlag() {
        var pending = new CompletableFuture<Snapshot>().orTimeout(5, TimeUnit.SECONDS);
        var system = new SystemTcpClient(client(SystemClient.class, (proxy, method, args) -> pending));

        Thread.currentThread().interrupt();
        try {
            assertThatThrownBy(() -> system.snapshot(SnapshotCompression.Stored, List.of(SystemSnapshotType.Test)))
                    .isInstanceOf(IggyClientException.class)
                    .hasCauseInstanceOf(InterruptedException.class);
            assertThat(pending).isCancelled();
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    private static <T> T client(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }
}
