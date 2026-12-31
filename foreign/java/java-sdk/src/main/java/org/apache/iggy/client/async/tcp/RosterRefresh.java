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

package org.apache.iggy.client.async.tcp;

import io.netty.buffer.Unpooled;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.serde.BytesDeserializer;
import org.apache.iggy.serde.CommandCode;

import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

final class RosterRefresh {
    private final Consumer<ClusterMetadata> observeTopology;
    private AsyncTcpConnection refreshSource;
    private CompletableFuture<Void> pendingRefresh;
    private long refreshGeneration;

    RosterRefresh(Consumer<ClusterMetadata> observeTopology) {
        this.observeTopology = observeTopology;
    }

    CompletableFuture<Void> shared(AsyncTcpConnection parent, long generation, long deadline) {
        CompletableFuture<Void> read;
        synchronized (this) {
            if (refreshSource == parent && refreshGeneration == generation && !pendingRefresh.isDone()) {
                return pendingRefresh.copy();
            }
            refreshSource = parent;
            refreshGeneration = generation;
            read = new CompletableFuture<>();
            pendingRefresh = read;
        }
        try {
            read(parent, deadline).whenComplete((ignored, error) -> {
                if (error == null) {
                    read.complete(null);
                } else {
                    read.completeExceptionally(error);
                }
            });
        } catch (RuntimeException error) {
            read.completeExceptionally(error);
        }
        return read;
    }

    CompletableFuture<Void> read(AsyncTcpConnection parent, long deadline) {
        return parent.sendRouted(
                        CommandCode.System.GET_CLUSTER_METADATA.getValue(),
                        Unpooled.EMPTY_BUFFER,
                        0,
                        deadline,
                        new AsyncTcpConnection.TransientFailoverState())
                .thenAccept(response -> {
                    try {
                        observeTopology.accept(BytesDeserializer.readClusterMetadata(response));
                    } finally {
                        response.release();
                    }
                });
    }
}
