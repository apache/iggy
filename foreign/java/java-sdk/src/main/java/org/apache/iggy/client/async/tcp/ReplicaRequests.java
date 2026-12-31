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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** A non-replicated request that the caller sends to a replica of its choice. */
final class ReplicaRequests {
    private ReplicaRequests() {}

    /**
     * Sends a non-replicated request to the replica with {@code replicaId} on its link, stamped with the session's
     * metadata watermark. An id that the roster does not name after a roster read fails with code 6. A lost link or a
     * refusal with code 58 goes to the same replica again until the deadline, which ends the call with code 58. Any
     * other reply, code 89 included, is the caller's, because the caller chose the node.
     */
    static CompletableFuture<ByteBuf> send(
            PollRouter router,
            Supplier<AsyncTcpConnection> coordinator,
            int replicaId,
            int code,
            byte[] payload,
            long deadline) {
        CompletableFuture<ByteBuf> result = new CompletableFuture<>();
        attempt(router, coordinator, replicaId, code, payload, deadline, result);
        return result;
    }

    @SuppressWarnings({"checkstyle:ParameterNumber", "checkstyle:NPathComplexity"})
    private static void attempt(
            PollRouter router,
            Supplier<AsyncTcpConnection> coordinator,
            int replicaId,
            int code,
            byte[] payload,
            long deadline,
            CompletableFuture<ByteBuf> result) {
        if (router.isStopped()) {
            result.completeExceptionally(router.stoppedError());
            return;
        }
        router.replicaLink(replicaId, deadline, true)
                .thenCompose(link -> link.sendRouted(
                        code,
                        Unpooled.wrappedBuffer(payload),
                        0,
                        deadline,
                        new AsyncTcpConnection.TransientFailoverState()))
                .whenComplete((response, error) -> {
                    if (error == null) {
                        if (!result.complete(response)) {
                            response.release();
                        }
                        return;
                    }
                    if (router.isStopped()) {
                        result.completeExceptionally(router.stoppedError());
                        return;
                    }
                    if (!PollPayloads.connectionFailed(error) && !PollPayloads.isNotAccepted(error)) {
                        result.completeExceptionally(PollPayloads.unwrap(error));
                        return;
                    }
                    long retry = TimeUnit.MILLISECONDS.toNanos(PollRouter.RETRY_INTERVAL_MILLIS);
                    if (result.isDone() || deadline - System.nanoTime() <= retry) {
                        result.completeExceptionally(PollRouter.notAccepted());
                        return;
                    }
                    try {
                        coordinator
                                .get()
                                .eventLoop()
                                .schedule(
                                        () -> attempt(router, coordinator, replicaId, code, payload, deadline, result),
                                        PollRouter.RETRY_INTERVAL_MILLIS,
                                        TimeUnit.MILLISECONDS);
                    } catch (RejectedExecutionException loopGone) {
                        result.completeExceptionally(PollRouter.notAccepted());
                    }
                });
    }
}
