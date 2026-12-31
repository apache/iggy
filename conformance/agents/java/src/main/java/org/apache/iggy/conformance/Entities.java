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

package org.apache.iggy.conformance;

import org.apache.iggy.client.async.reader.IggyConsumer;
import org.apache.iggy.client.async.reader.PartitionReader;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.message.PolledMessages;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

/** The clients, readers and consumers of the agent by entity id, and the last poll of each client. */
final class Entities {

    /** A close can wait for the reply of a committing poll, which ends at its request timeout. */
    private static final long CLOSE_TIMEOUT_SECONDS = 60;

    private static final Logger log = LoggerFactory.getLogger(Entities.class);

    private final Map<String, AsyncIggyTcpClient> clients = new ConcurrentHashMap<>();
    private final Map<String, Guarded<PartitionReader>> readers = new ConcurrentHashMap<>();
    private final Map<String, Guarded<IggyConsumer>> consumers = new ConcurrentHashMap<>();
    /**
     * The last {@code poll_messages} answer of each client that the agent answered with, whose checkpoints the position
     * methods take. It belongs to the client, so the poll of a closed client never reaches a new client of its name.
     */
    private final Map<AsyncIggyTcpClient, PolledMessages> polls = new ConcurrentHashMap<>();

    AsyncIggyTcpClient client(String entity) {
        return clients.get(entity);
    }

    Guarded<PartitionReader> reader(String entity) {
        return readers.get(entity);
    }

    Guarded<IggyConsumer> consumer(String entity) {
        return consumers.get(entity);
    }

    PolledMessages poll(String entity) {
        AsyncIggyTcpClient client = clients.get(entity);
        return client == null ? null : polls.get(client);
    }

    void keepClient(Call call, String entity, AsyncIggyTcpClient client) {
        keep(call, clients, entity, client, AsyncIggyTcpClient::close);
    }

    void keepReader(Call call, String entity, PartitionReader reader) {
        keep(call, readers, entity, new Guarded<>(reader), kept -> kept.value().closeAsync());
    }

    void keepConsumer(Call call, String entity, IggyConsumer consumer) {
        keep(
                call,
                consumers,
                entity,
                new Guarded<>(consumer),
                kept -> kept.value().shutdown());
    }

    /** Keeps the batch of a poll for the checkpoints of later calls of its client, once the agent answers with it. */
    void keepPoll(Call call, AsyncIggyTcpClient client, PolledMessages polled) {
        call.whenAnswered(() -> polls.put(client, polled));
        call.checkNotCancelled();
    }

    /**
     * Keeps an entity that the call made. A reset cancels the call before it closes the entities, so it would not find
     * the entity of a cancelled call. That one is closed here, and does not reach the next test.
     */
    private static <T> void keep(
            Call call, Map<String, T> kept, String entity, T made, Function<T, CompletableFuture<Void>> close) {
        T unused = call.register(made, () -> kept.put(entity, made));
        if (unused != null) {
            await(close.apply(unused), entity);
        }
        call.checkNotCancelled();
    }

    void close(String entity) {
        Guarded<IggyConsumer> consumer = consumers.remove(entity);
        if (consumer != null) {
            await(consumer.value().shutdown(), entity);
        }
        Guarded<PartitionReader> reader = readers.remove(entity);
        if (reader != null) {
            await(reader.value().closeAsync(), entity);
        }
        AsyncIggyTcpClient client = clients.remove(entity);
        if (client != null) {
            polls.remove(client);
            await(client.close(), entity);
        }
    }

    /** Closes the readers and the consumers first, because they store offsets and leave groups through a client. */
    void closeAll() {
        List.copyOf(consumers.keySet()).forEach(this::close);
        List.copyOf(readers.keySet()).forEach(this::close);
        List.copyOf(clients.keySet()).forEach(this::close);
    }

    private static void await(CompletableFuture<Void> closing, String entity) {
        try {
            closing.get(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException error) {
            log.warn("Cannot close {}: {}", entity, error.toString());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** A reader or a consumer, with the lock that lets one call at a time take its next batch or message. */
    record Guarded<T>(T value, ReentrantLock lock) {
        Guarded(T value) {
            this(value, new ReentrantLock());
        }
    }
}
