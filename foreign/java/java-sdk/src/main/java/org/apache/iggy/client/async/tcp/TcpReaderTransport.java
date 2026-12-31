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
import org.apache.iggy.client.async.reader.ReaderTransport;
import org.apache.iggy.client.async.reader.TopicDirectory;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumergroup.ConsumerGroupAssignment;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyResourceNotFoundException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.BytesSerializer;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;

/** The reads of a reader over TCP: one fetch per primary, sent to the primary of its partitions. */
final class TcpReaderTransport implements ReaderTransport {
    private final AsyncIggyTcpClient client;
    private final StreamId stream;
    private final TopicId topic;
    private final Consumer consumer;
    private final byte[] encodedTopic;
    // The committing reads whose outcome is not known yet, cancelled ones included.
    private final Set<AsyncTcpConnection.TransientFailoverState> committing = ConcurrentHashMap.newKeySet();

    TcpReaderTransport(AsyncIggyTcpClient client, StreamId stream, TopicId topic, Consumer consumer) {
        this.client = client;
        this.stream = stream;
        this.topic = topic;
        this.consumer = consumer;
        ByteBuf encoded = BytesSerializer.toBytes(stream);
        ByteBuf topicBytes = BytesSerializer.toBytes(topic);
        try {
            encoded.writeBytes(topicBytes);
        } finally {
            topicBytes.release();
        }
        this.encodedTopic = PollPayloads.takeBytes(encoded);
    }

    @Override
    public boolean group() {
        return consumer.kind() == Consumer.Kind.ConsumerGroup;
    }

    @Override
    public CompletableFuture<List<List<Long>>> groups(List<Long> partitions) {
        return messages().readinessGroups(stream, topic, partitions);
    }

    @Override
    public long destinationsGeneration() {
        return messages().destinationsGeneration(encodedTopic);
    }

    @Override
    public CompletableFuture<List<FetchedMessages>> read(
            Map<Long, PollingStrategy> targets, long count, boolean commit, DeferredPollOptions options) {
        // A fetch needs the reply margin also without a wait.
        DeferredPollOptions fetch =
                options.requestTimeout().compareTo(options.maxWait().plus(DeferredPollOptions.REPLY_MARGIN)) < 0
                        ? options.withRequestTimeout(options.maxWait().plus(DeferredPollOptions.REPLY_MARGIN))
                        : options;
        if (!commit) {
            return messages().fetchMessages(stream, topic, targets, consumer, count, commit, fetch);
        }
        AsyncTcpConnection.TransientFailoverState state = messages().startCall();
        // A fetch that the client refuses before the send throws here, and its state was never sent.
        CompletableFuture<List<FetchedMessages>> read =
                messages().fetchMessages(stream, topic, targets, consumer, count, commit, fetch, state);
        committing.add(state);
        read.whenComplete((sections, error) -> {
            if (!read.isCancelled()) {
                committing.remove(state);
            }
        });
        return read;
    }

    @Override
    public CompletableFuture<List<DecodedSection>> readDecoded(
            Map<Long, PollingStrategy> targets,
            long count,
            boolean commit,
            DeferredPollOptions options,
            Executor decodeExecutor) {
        DeferredPollOptions fetch =
                options.requestTimeout().compareTo(options.maxWait().plus(DeferredPollOptions.REPLY_MARGIN)) < 0
                        ? options.withRequestTimeout(options.maxWait().plus(DeferredPollOptions.REPLY_MARGIN))
                        : options;
        AsyncTcpConnection.TransientFailoverState state = messages().startCall();
        CompletableFuture<List<DecodedSection>> read = messages()
                .fetchMessagesDecoded(stream, topic, targets, consumer, count, commit, fetch, state, decodeExecutor);
        if (commit) {
            committing.add(state);
            read.whenComplete((sections, error) -> {
                if (!read.isCancelled()) {
                    committing.remove(state);
                }
            });
        }
        return read;
    }

    @Override
    public CompletableFuture<PolledMessages> poll(
            long partition, PollingStrategy strategy, long count, DeferredPollOptions options) {
        return messages()
                .pollMessagesDeferred(stream, topic, Optional.of(partition), consumer, strategy, count, false, options);
    }

    @Override
    public CompletableFuture<PartitionContext> pollContext(
            long partition, PollingStrategy strategy, long count, DeferredPollOptions options) {
        return messages().pollContext(stream, topic, partition, consumer, strategy, count, options);
    }

    @Override
    public CompletableFuture<Void> store(long partition, BigInteger offset, PartitionContext context) {
        return client.consumerOffsets().storeConsumerOffset(stream, topic, partition, consumer, offset, context);
    }

    @Override
    public CompletableFuture<Void> delete(long partition, PartitionContext context) {
        return ((ConsumerOffsetsTcpClient) client.consumerOffsets())
                .deleteConsumerOffset(stream, topic, partition, consumer, context);
    }

    @Override
    public BigInteger metadataWatermark() {
        return new BigInteger(Long.toUnsignedString(client.metadataWatermark()));
    }

    @Override
    public CompletableFuture<Optional<ConsumerOffsetInfo>> storedOffset(long partition) {
        return client.consumerOffsets().getConsumerOffset(stream, topic, Optional.of(partition), consumer);
    }

    /**
     * Joins the consumer group. The server answers the join of a missing group with {@code consumer_group_id_not_found},
     * also for a group named by text. The other SDKs look the group up before they join it, and report a missing one as
     * {@code consumer_group_name_not_found}, so the join reports that code too. The raw code of the error stays the code
     * that the server sent.
     */
    @Override
    public CompletableFuture<Void> join() {
        return client.consumerGroups()
                .joinConsumerGroup(stream, topic, consumer.id())
                .exceptionallyCompose(error -> CompletableFuture.failedFuture(joinError(error)));
    }

    private Throwable joinError(Throwable error) {
        Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        if (!(cause instanceof IggyServerException server)
                || server.getErrorCode() != IggyErrorCode.CONSUMER_GROUP_ID_NOT_FOUND) {
            return cause;
        }
        var missing = new IggyResourceNotFoundException(
                IggyErrorCode.CONSUMER_GROUP_NAME_NOT_FOUND,
                server.getRawErrorCode(),
                "Consumer group " + consumer.id() + " for topic " + topic + " in stream " + stream + " was not found",
                Optional.empty(),
                Optional.empty());
        missing.initCause(cause);
        return missing;
    }

    @Override
    public CompletableFuture<Optional<ConsumerGroupAssignment>> assignment() {
        return client.consumerGroups().syncConsumerGroup(stream, topic, consumer.id());
    }

    @Override
    public CompletableFuture<Void> leave() {
        return client.consumerGroups().leaveConsumerGroup(stream, topic, consumer.id());
    }

    @Override
    public CompletableFuture<Void> abandon(long operationId) {
        return client.abandonOperation(operationId);
    }

    @Override
    public CompletableFuture<Void> cancelledReadsSettled() {
        return messages().cancelledReadsSettled();
    }

    @Override
    public CompletableFuture<Void> abandonLost() {
        List<CompletableFuture<Void>> abandons = committing.stream()
                .filter(state -> state.ticket() != null && state.ticket().fetchRetained())
                .map(state -> client.abandonOperation(state.ticket().operationId()))
                .toList();
        committing.clear();
        return CompletableFuture.allOf(abandons.toArray(CompletableFuture[]::new));
    }

    @Override
    public Optional<TopicDirectory> directory() {
        return Optional.of(new TcpTopicDirectory(client, stream, topic, consumer));
    }

    private MessagesTcpClient messages() {
        return (MessagesTcpClient) client.messages();
    }
}
