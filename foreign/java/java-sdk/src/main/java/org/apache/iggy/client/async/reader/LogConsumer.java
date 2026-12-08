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

package org.apache.iggy.client.async.reader;

import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.PollingStrategy;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** The consumer of one topic of an {@link IggyGeoConsumer}: an {@link IggyConsumer}, or a fake in the tests. */
interface LogConsumer {

    static LogConsumer of(IggyConsumer consumer) {
        return new LogConsumer() {
            @Override
            public Optional<ReceivedMessage> poll() {
                return consumer.poll();
            }

            @Override
            public CompletableFuture<Void> awaitHeld() {
                return consumer.awaitHeld();
            }

            @Override
            public void countUncounted() {
                consumer.countUncounted();
            }

            @Override
            public CompletableFuture<Void> commit(Checkpoint checkpoint) {
                return consumer.commit(checkpoint);
            }

            @Override
            public CompletableFuture<Void> mark(Checkpoint checkpoint) {
                return consumer.mark(checkpoint);
            }

            @Override
            public CompletableFuture<Void> seek(long partitionId, PollingStrategy start) {
                return consumer.seek(partitionId, start);
            }

            @Override
            public CompletableFuture<Void> shutdown() {
                return consumer.shutdown();
            }
        };
    }

    /** See {@link IggyConsumer#poll()}: the next message at once, handed over as {@link IggyConsumer#next()} does. */
    Optional<ReceivedMessage> poll();

    /** See {@link IggyConsumer#awaitHeld()}: completes once {@link #poll()} has a message. Hands nothing over. */
    CompletableFuture<Void> awaitHeld();

    /** Under {@code CommitAfter.PROCESSING}, counts the message that {@link #next()} handed over last. */
    void countUncounted();

    CompletableFuture<Void> commit(Checkpoint checkpoint);

    CompletableFuture<Void> mark(Checkpoint checkpoint);

    CompletableFuture<Void> seek(long partitionId, PollingStrategy start);

    CompletableFuture<Void> shutdown();
}
