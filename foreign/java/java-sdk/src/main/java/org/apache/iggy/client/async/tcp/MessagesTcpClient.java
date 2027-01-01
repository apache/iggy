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
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.iggy.client.async.MessagesClient;
import org.apache.iggy.client.async.reader.ReaderTransport;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyResourceNotFoundException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.hash.XxHash32;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PartitioningKind;
import org.apache.iggy.message.PollOptions;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.message.SendMessagesResponse;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.BytesDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.apache.iggy.serde.BytesSerializer.encodeMessagesBatchInto;
import static org.apache.iggy.serde.BytesSerializer.toBytes;

/**
 * Async TCP implementation of MessagesClient using Netty for non-blocking I/O.
 *
 * <p>Its futures complete on the client event loop, as the callbacks section of {@link AsyncIggyTcpClient} says.
 */
public class MessagesTcpClient implements MessagesClient {

    private static final Logger log = LoggerFactory.getLogger(MessagesTcpClient.class);

    /**
     * A generation-fenced group poll is answered with an empty poll body
     * carrying this sentinel partition id, telling the client to re-sync its
     * assignment and retry; mirrors RESYNC_REQUIRED_PARTITION_SENTINEL in
     * core/common/src/lib.rs.
     */
    private static final long RESYNC_REQUIRED_PARTITION_SENTINEL = 0xFFFF_FFFFL;

    private static final int GROUP_POLL_MAX_ATTEMPTS = 2;
    private static final int PARTITION_NOT_OWNED_ERROR_CODE = 5009;

    /**
     * Staleness budget for group assignments. They re-fetch on the next use once
     * this old, so a partition-count change or rebalance is picked up without
     * a background refresher thread.
     */
    private static final Duration ROUTING_CACHE_REFRESH = Duration.ofSeconds(5);

    // The requests that name partitions in a partition id error.
    private static final String READINESS_GROUPS = "readiness group";
    private static final String FETCH = "fetch";
    private static final String POLL = "poll";

    private static final String ONE_SHOT_AUTO_COMMIT = "A poll of one partition has nothing to count for an automatic"
            + " commit. Use a partition reader, or poll with OnRead or Manual and store checkpoints.";

    // A 106 names one partition, so the server answers INVALID_COMMAND for a group poll without one.
    private static final String DEFERRED_GROUP_POLL_WITHOUT_PARTITION =
            "A deferred group poll needs a partition id." + " Use a partition reader to read the whole assignment.";

    private final ClientRoutingState routingState;
    private final ConsumerGroupsTcpClient consumerGroupsClient;
    private final PollRouter pollRouter;

    /**
     * Creates a low-level client on the supplied connection without primary routing.
     * Use {@code Iggy.tcpClientBuilder()} for clustered polling so the
     * coordinator retains group membership while data connections reach primaries.
     */
    public MessagesTcpClient(Supplier<AsyncTcpConnection> connectionSupplier) {
        this(connectionSupplier, new ClientRoutingState());
    }

    MessagesTcpClient(Supplier<AsyncTcpConnection> connectionSupplier, ClientRoutingState routingState) {
        this(connectionSupplier, routingState, null);
    }

    MessagesTcpClient(
            Supplier<AsyncTcpConnection> connectionSupplier, ClientRoutingState routingState, PollRouter pollRouter) {
        this(connectionSupplier, routingState, pollRouter, new ConsumerGroupsTcpClient(connectionSupplier));
    }

    // The joins of the client must go through this consumer groups client: a join clears the last sync reply of its
    // group there, and a group poll compares its sync reply with it.
    MessagesTcpClient(
            Supplier<AsyncTcpConnection> connectionSupplier,
            ClientRoutingState routingState,
            PollRouter pollRouter,
            ConsumerGroupsTcpClient consumerGroupsClient) {
        this.routingState = routingState;
        this.consumerGroupsClient = consumerGroupsClient;
        this.pollRouter = pollRouter == null ? new PollRouter(connectionSupplier, null) : pollRouter;
    }

    @Override
    public CompletableFuture<PolledMessages> pollMessages(
            StreamId streamId,
            TopicId topicId,
            Optional<Long> partitionId,
            Consumer consumer,
            PollingStrategy strategy,
            Long count,
            boolean autoCommit) {
        return pollMessagesImpl(streamId, topicId, partitionId, consumer, strategy, count, autoCommit, null);
    }

    @Override
    public CompletableFuture<PolledMessages> pollMessages(
            StreamId streamId,
            TopicId topicId,
            long partitionId,
            Consumer consumer,
            PollingStrategy strategy,
            PollOptions options) {
        requireWirePartitionIds(List.of(partitionId), POLL);
        strategy.requirePartition(partitionId);
        options.validate();
        if (options.autoCommit().isPresent()) {
            throw new IggyValidationException(
                    IggyErrorCode.INVALID_CONFIGURATION,
                    IggyErrorCode.INVALID_CONFIGURATION.getCode(),
                    ONE_SHOT_AUTO_COMMIT,
                    Optional.empty(),
                    Optional.empty());
        }
        return pollMessagesImpl(
                streamId,
                topicId,
                Optional.of(partitionId),
                consumer,
                strategy,
                options.count(),
                options.commitsOnRead(),
                options.deferredOptions());
    }

    @Override
    public CompletableFuture<PolledMessages> pollMessagesDeferred(
            StreamId streamId,
            TopicId topicId,
            Optional<Long> partitionId,
            Consumer consumer,
            PollingStrategy strategy,
            Long count,
            boolean autoCommit,
            DeferredPollOptions options) {
        if (consumer.kind() == Consumer.Kind.ConsumerGroup && partitionId.isEmpty()) {
            throw new IggyValidationException(
                    IggyErrorCode.INVALID_COMMAND,
                    IggyErrorCode.INVALID_COMMAND.getCode(),
                    DEFERRED_GROUP_POLL_WITHOUT_PARTITION,
                    Optional.empty(),
                    Optional.empty());
        }
        options.validate(count);
        return pollMessagesImpl(streamId, topicId, partitionId, consumer, strategy, count, autoCommit, options);
    }

    /**
     * A deferred poll of one partition that stores nothing and reads only the context of its reply. It decodes no
     * message, so a message that does not decode cannot fail it.
     */
    CompletableFuture<PartitionContext> pollContext(
            StreamId streamId,
            TopicId topicId,
            long partitionId,
            Consumer consumer,
            PollingStrategy strategy,
            long count,
            DeferredPollOptions options) {
        consumer.requirePollable();
        options.validate(count);
        long deadline = System.nanoTime() + options.requestTimeout().toNanos();
        return pollRouter.onClientLoop(pollPartition(
                streamId,
                topicId,
                Optional.of(partitionId),
                consumer,
                strategy,
                count,
                false,
                options,
                deadline,
                pollRouter.startCall(),
                BytesDeserializer::readPolledContext));
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private CompletableFuture<PolledMessages> pollMessagesImpl(
            StreamId streamId,
            TopicId topicId,
            Optional<Long> partitionId,
            Consumer consumer,
            PollingStrategy strategy,
            Long count,
            boolean autoCommit,
            DeferredPollOptions options) {
        consumer.requirePollable();
        long deadline = options == null
                ? pollRouter.operationDeadline()
                : System.nanoTime() + options.requestTimeout().toNanos();
        var state = pollRouter.startCall();
        if (consumer.kind() == Consumer.Kind.ConsumerGroup && partitionId.isEmpty()) {
            // The VSR broker fences group polls against unowned partitions
            // instead of picking one, so the partition is selected here from
            // the member's synced assignment, matching the Rust SDK.
            CallCancellation cancellation = new CallCancellation();
            CompletableFuture<PolledMessages> result = pollGroupMessages(
                    streamId,
                    topicId,
                    consumer,
                    strategy,
                    count,
                    autoCommit,
                    GROUP_POLL_MAX_ATTEMPTS,
                    cancellation,
                    deadline,
                    state);
            result.whenComplete((response, error) -> {
                if (result.isCancelled()) {
                    cancellation.cancel();
                }
            });
            return pollRouter.onClientLoop(result);
        }
        return pollRouter.onClientLoop(pollPartition(
                streamId,
                topicId,
                partitionId,
                consumer,
                strategy,
                count,
                autoCommit,
                options,
                deadline,
                state,
                BytesDeserializer::readPolledMessages));
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private <T> CompletableFuture<T> pollPartition(
            StreamId streamId,
            TopicId topicId,
            Optional<Long> partitionId,
            Consumer consumer,
            PollingStrategy strategy,
            Long count,
            boolean autoCommit,
            DeferredPollOptions options,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state,
            Function<ByteBuf, T> decode) {
        var payload = pollBody(streamId, topicId, partitionId, consumer, strategy, count, autoCommit, options);
        CompletableFuture<ByteBuf> sent = pollRouter.partitionRequest(
                options == null
                        ? org.apache.iggy.serde.CommandCode.Messages.POLL.getValue()
                        : org.apache.iggy.serde.CommandCode.Messages.POLL_DEFERRED.getValue(),
                payload,
                strategy.context(),
                deadline,
                state.nextHistory());
        return TcpConnectionSupport.mapResponse(sent, response -> {
            try {
                return decode.apply(response);
            } finally {
                response.release();
            }
        });
    }

    /** The body of a poll, and of a deferred poll when {@code options} is set. */
    @SuppressWarnings("checkstyle:ParameterNumber")
    static ByteBuf pollBody(
            StreamId streamId,
            TopicId topicId,
            Optional<Long> partitionId,
            Consumer consumer,
            PollingStrategy strategy,
            long count,
            boolean autoCommit,
            DeferredPollOptions options) {
        var payload = Unpooled.buffer();
        writeAndRelease(payload, toBytes(consumer));
        writeAndRelease(payload, toBytes(streamId));
        writeAndRelease(payload, toBytes(topicId));
        writeAndRelease(payload, toBytes(partitionId));
        writeAndRelease(payload, toBytes(strategy));
        payload.writeIntLE((int) count);
        payload.writeByte(autoCommit ? 1 : 0);
        // Each write sends what the deadline of the call leaves of these budgets.
        if (options != null) {
            PollPayloads.writeDeferredOptions(payload, options);
        }
        return payload;
    }

    CompletableFuture<ByteBuf> sendPoll(ByteBuf payload, Optional<PartitionContext> context) {
        return pollRouter.poll(payload, context);
    }

    /**
     * Groups {@code partitions} by their primary, with at most 1000 partitions in a group, in the order of
     * {@code partitions}. A partition without a known route costs a route lookup. A client in a rack also groups them
     * by the node that reads them.
     */
    CompletableFuture<List<List<Long>>> readinessGroups(StreamId streamId, TopicId topicId, List<Long> partitions) {
        requireWirePartitionIds(partitions, READINESS_GROUPS);
        ByteBuf topic = toBytes(streamId);
        writeAndRelease(topic, toBytes(topicId));
        return pollRouter.onClientLoop(pollRouter
                .racks()
                .readinessGroups(
                        PollPayloads.takeBytes(topic),
                        List.copyOf(partitions),
                        pollRouter.operationDeadline(),
                        pollRouter.startCall()));
    }

    /**
     * The {@link RackRouting#destinationsGeneration} of a topic, which moves when the nodes that read its partitions
     * may have changed.
     *
     * @param topic the encoded stream and topic identifiers
     */
    long destinationsGeneration(byte[] topic) {
        return pollRouter.racks().destinationsGeneration(topic);
    }

    /** Completes once no committing read of this client that was cancelled after its send still waits for its reply. */
    CompletableFuture<Void> cancelledReadsSettled() {
        return pollRouter.sessionOwner().cancelledReadsSettled();
    }

    /**
     * Fetches the partitions of one primary in one request, sent to the primary of the first target, as a reader
     * reads one readiness group. A committing fetch whose reply is lost fails with
     * {@link IggyErrorCode#FETCH_PROGRESS_UNCERTAIN} and blocks its partitions until the reader abandons it.
     */
    CompletableFuture<List<FetchedMessages>> fetchMessages(
            StreamId streamId,
            TopicId topicId,
            Map<Long, PollingStrategy> targets,
            Consumer consumer,
            Long count,
            boolean autoCommit,
            DeferredPollOptions options) {
        return fetchMessages(streamId, topicId, targets, consumer, count, autoCommit, options, pollRouter.startCall());
    }

    /** {@link #fetchMessages}, under a call state whose ticket the caller keeps, to see a retained outcome later. */
    @SuppressWarnings("checkstyle:ParameterNumber")
    CompletableFuture<List<FetchedMessages>> fetchMessages(
            StreamId streamId,
            TopicId topicId,
            Map<Long, PollingStrategy> targets,
            Consumer consumer,
            Long count,
            boolean autoCommit,
            DeferredPollOptions options,
            AsyncTcpConnection.TransientFailoverState state) {
        consumer.requirePollable();
        requireWirePartitionIds(targets.keySet(), FETCH);
        FetchMessages.validate(targets, count, options);
        long deadline = System.nanoTime() + options.requestTimeout().toNanos();
        ByteBuf topic = toBytes(streamId);
        writeAndRelease(topic, toBytes(topicId));
        return pollRouter.onClientLoop(FetchMessages.start(
                pollRouter,
                PollPayloads.takeBytes(toBytes(consumer)),
                PollPayloads.takeBytes(topic),
                new LinkedHashMap<>(targets),
                count,
                autoCommit,
                options,
                deadline,
                state));
    }

    /** {@link #fetchMessages}, decoding sections directly on {@code decodeExecutor} without copying record bytes. */
    @SuppressWarnings("checkstyle:ParameterNumber")
    CompletableFuture<List<ReaderTransport.DecodedSection>> fetchMessagesDecoded(
            StreamId streamId,
            TopicId topicId,
            Map<Long, PollingStrategy> targets,
            Consumer consumer,
            Long count,
            boolean autoCommit,
            DeferredPollOptions options,
            AsyncTcpConnection.TransientFailoverState state,
            Executor decodeExecutor) {
        consumer.requirePollable();
        requireWirePartitionIds(targets.keySet(), FETCH);
        FetchMessages.validate(targets, count, options);
        long deadline = System.nanoTime() + options.requestTimeout().toNanos();
        ByteBuf topic = toBytes(streamId);
        writeAndRelease(topic, toBytes(topicId));
        return FetchMessages.startDecoded(
                pollRouter,
                PollPayloads.takeBytes(toBytes(consumer)),
                PollPayloads.takeBytes(topic),
                new LinkedHashMap<>(targets),
                count,
                autoCommit,
                options,
                deadline,
                state,
                decodeExecutor);
    }

    AsyncTcpConnection.TransientFailoverState startCall() {
        return pollRouter.startCall();
    }

    @Override
    public CompletableFuture<SendMessagesResponse> sendMessages(
            StreamId streamId, TopicId topicId, Partitioning partitioning, List<Message> messages) {
        long deadline = pollRouter.operationDeadline();
        var state = pollRouter.startCall();
        if (partitioning.kind() == PartitioningKind.PartitionId) {
            return pollRouter.onClientLoop(
                    sendDirectToPartition(streamId, topicId, partitioning, messages, deadline, state));
        }
        Partitioning frozenPartitioning =
                new Partitioning(partitioning.kind(), partitioning.value().clone());
        ByteBuf batch = freezeMessages(messages);
        CallCancellation cancellation = new CallCancellation();
        CompletableFuture<SendMessagesResponse> inner;
        try {
            inner = sendResolved(streamId, topicId, frozenPartitioning, batch, deadline, false, cancellation, state);
        } catch (RuntimeException | Error error) {
            batch.release();
            throw error;
        }
        CompletableFuture<SendMessagesResponse> caller = new CompletableFuture<>();
        caller.whenComplete((response, error) -> {
            if (caller.isCancelled()) {
                cancellation.cancel();
            }
        });
        inner.whenComplete((response, error) -> {
            batch.release();
            if (error == null) {
                caller.complete(response);
            } else {
                caller.completeExceptionally(error);
            }
        });
        return pollRouter.onClientLoop(caller);
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private CompletableFuture<SendMessagesResponse> sendResolved(
            StreamId streamId,
            TopicId topicId,
            Partitioning partitioning,
            ByteBuf batch,
            long deadline,
            boolean refreshed,
            CallCancellation cancellation,
            AsyncTcpConnection.TransientFailoverState state) {
        return resolvePartitioning(streamId, topicId, partitioning, deadline, cancellation, state)
                .thenCompose(resolved -> {
                    if (cancellation.isCancelled()) {
                        return CompletableFuture.failedFuture(new CancellationException());
                    }
                    var sent = sendToPartition(streamId, topicId, resolved, batch, deadline, state);
                    cancellation.track(sent);
                    return sent;
                })
                .exceptionallyCompose(error -> {
                    Throwable cause = unwrapCompletion(error);
                    if (!refreshed
                            && !cancellation.isCancelled()
                            && cause instanceof IggyServerException server
                            && server.getRawErrorCode() == IggyErrorCode.PARTITION_NOT_FOUND.getCode()) {
                        pollRouter.invalidateTopic(streamId, topicId);
                        return sendResolved(
                                streamId, topicId, partitioning, batch, deadline, true, cancellation, state);
                    }
                    return CompletableFuture.failedFuture(error);
                });
    }

    private CompletableFuture<SendMessagesResponse> sendDirectToPartition(
            StreamId streamId,
            TopicId topicId,
            Partitioning partitioning,
            List<Message> messages,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state) {
        byte[] partitionValue = partitioning.value().clone();
        int identifiersLength = streamId.getSize() + topicId.getSize();
        int metadataLength = identifiersLength + 2 + partitionValue.length + Integer.BYTES;
        int estimatedBatch = estimateBatchBytes(messages);
        ByteBuf payload = ByteBufAllocator.DEFAULT.directBuffer(metadataLength + Integer.BYTES + estimatedBatch);
        ByteBuf contextPayload = null;
        CompletableFuture<ByteBuf> sent;
        try {
            payload.writeIntLE(metadataLength);
            writeAndRelease(payload, toBytes(streamId));
            writeAndRelease(payload, toBytes(topicId));
            payload.writeByte(partitioning.kind().asCode());
            payload.writeByte(partitionValue.length);
            payload.writeBytes(partitionValue);
            payload.writeIntLE(messages.size());
            encodeMessagesBatchInto(payload, messages);
            contextPayload = Unpooled.buffer(identifiersLength + partitionValue.length);
            contextPayload.writeBytes(payload, Integer.BYTES, identifiersLength);
            contextPayload.writeBytes(partitionValue);
            sent = pollRouter.sendMessages(payload, contextPayload, deadline, state.nextHistory());
        } catch (RuntimeException | Error error) {
            if (contextPayload != null && contextPayload.refCnt() > 0) {
                contextPayload.release();
            }
            payload.release();
            throw error;
        }
        return mapSendResponse(sent);
    }

    private CompletableFuture<SendMessagesResponse> sendToPartition(
            StreamId streamId,
            TopicId topicId,
            Partitioning partitioning,
            ByteBuf batch,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state) {

        int identifiersLength = streamId.getSize() + topicId.getSize();
        int metadataLength = identifiersLength + partitioning.getSize() + Integer.BYTES;
        ByteBuf metadata = ByteBufAllocator.DEFAULT.directBuffer(metadataLength, metadataLength);
        ByteBuf payload = metadata;
        ByteBuf contextPayload = null;

        CompletableFuture<ByteBuf> sent;
        try {
            metadata.writeIntLE(metadataLength);
            writeAndRelease(metadata, toBytes(streamId));
            writeAndRelease(metadata, toBytes(topicId));
            writeAndRelease(metadata, toBytes(partitioning));
            contextPayload = Unpooled.buffer(identifiersLength + partitioning.value().length);
            contextPayload.writeBytes(metadata, Integer.BYTES, identifiersLength);
            contextPayload.writeBytes(partitioning.value());
            CompositeByteBuf combined = ByteBufAllocator.DEFAULT.compositeDirectBuffer(2);
            combined.addComponents(true, metadata, batch.retainedSlice());
            payload = combined;
            sent = pollRouter.sendMessages(payload, contextPayload, deadline, state.nextHistory());
        } catch (RuntimeException | Error error) {
            if (contextPayload != null && contextPayload.refCnt() > 0) {
                contextPayload.release();
            }
            payload.release();
            throw error;
        }
        return mapSendResponse(sent);
    }

    private static CompletableFuture<SendMessagesResponse> mapSendResponse(CompletableFuture<ByteBuf> sent) {
        return TcpConnectionSupport.mapResponse(sent, response -> {
            try {
                return BytesDeserializer.readSendMessagesResponse(response);
            } catch (RuntimeException e) {
                // The batch is already committed server-side; failing here would
                // trigger a spurious resend, so a malformed confirmation degrades
                // to an empty one.
                log.warn("Discarding malformed send confirmation: {}", e.getMessage());
                return SendMessagesResponse.empty();
            } finally {
                response.release();
            }
        });
    }

    private static ByteBuf freezeMessages(List<Message> messages) {
        ByteBuf batch = ByteBufAllocator.DEFAULT.directBuffer(Integer.BYTES + estimateBatchBytes(messages));
        try {
            batch.writeIntLE(messages.size());
            encodeMessagesBatchInto(batch, messages);
            return batch;
        } catch (RuntimeException | Error error) {
            batch.release();
            throw error;
        }
    }

    private static int estimateBatchBytes(List<Message> messages) {
        long estimate = 256L + (long) messages.size() * MessageHeader.SIZE;
        for (int index = 0, size = messages.size(); index < size; index++) {
            Message message = messages.get(index);
            if (message != null && message.payload() != null) {
                estimate += message.payload().length;
            }
        }
        return (int) Math.min(estimate, Integer.MAX_VALUE - 64);
    }

    private static void writeAndRelease(ByteBuf destination, ByteBuf source) {
        try {
            destination.writeBytes(source);
        } finally {
            source.release();
        }
    }

    // A wider id would wrap around on the wire and name another partition.
    private static void requireWirePartitionIds(Collection<Long> partitions, String request) {
        for (Long partition : partitions) {
            if (partition == null || partition < 0 || partition > FetchMessages.MAX_PARTITION_ID) {
                throw new IggyInvalidArgumentException("Partition id " + partition + " of a " + request
                        + " is not between 0 and " + FetchMessages.MAX_PARTITION_ID);
            }
        }
    }

    /**
     * One group-poll attempt: sync the assignment when missing or stale, pick
     * the next assigned partition round-robin, poll it explicitly, and on a
     * generation fence (the re-sync sentinel), drop the cached assignment and retry. The attempt budget allows one
     * re-sync after the coordinator rejects a stale assignment, then one
     * retry; an exhausted budget is an empty poll, not an error. A
     * partition-not-owned error is returned without retry.
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    private CompletableFuture<PolledMessages> pollGroupMessages(
            StreamId streamId,
            TopicId topicId,
            Consumer consumer,
            PollingStrategy strategy,
            Long count,
            boolean autoCommit,
            int attemptsLeft,
            CallCancellation cancellation,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state) {
        RuntimeException failure = cancellation.failure(state);
        if (failure != null) {
            return CompletableFuture.failedFuture(failure);
        }
        if (attemptsLeft == 0) {
            return CompletableFuture.completedFuture(emptyPolledMessages());
        }
        var groupKey = ClientRoutingState.groupKey(streamId, topicId, consumer.id());
        return ensureFreshAssignment(streamId, topicId, consumer, groupKey, deadline, cancellation, state)
                .thenCompose(ignored -> {
                    RuntimeException continuationFailure = cancellation.failure(state);
                    if (continuationFailure != null) {
                        return CompletableFuture.failedFuture(continuationFailure);
                    }
                    var partitionId = routingState.nextGroupPartition(groupKey);
                    if (partitionId.isEmpty()) {
                        if (routingState.assignment(groupKey).isPresent()) {
                            // a member owning no partitions polls nothing
                            return CompletableFuture.completedFuture(emptyPolledMessages());
                        }
                        return CompletableFuture.failedFuture(new IggyResourceNotFoundException(
                                IggyErrorCode.CONSUMER_GROUP_MEMBER_NOT_FOUND,
                                IggyErrorCode.CONSUMER_GROUP_MEMBER_NOT_FOUND.getCode(),
                                "Cannot poll consumer group " + consumer.id() + " for topic " + topicId + " in stream "
                                        + streamId + ": this client is not a member, join the group first",
                                Optional.empty(),
                                Optional.empty()));
                    }
                    CompletableFuture<PolledMessages> polledPartition = pollPartition(
                            streamId,
                            topicId,
                            Optional.of(partitionId.getAsLong()),
                            consumer,
                            strategy,
                            count,
                            autoCommit,
                            null,
                            deadline,
                            state,
                            BytesDeserializer::readPolledMessages);
                    cancellation.track(polledPartition);
                    return polledPartition
                            .thenCompose(polled -> {
                                if (polled.messages().isEmpty()
                                        && polled.partitionId() == RESYNC_REQUIRED_PARTITION_SENTINEL) {
                                    routingState.invalidateAssignment(groupKey);
                                    return pollGroupMessages(
                                            streamId,
                                            topicId,
                                            consumer,
                                            strategy,
                                            count,
                                            autoCommit,
                                            attemptsLeft - 1,
                                            cancellation,
                                            deadline,
                                            state);
                                }
                                return CompletableFuture.completedFuture(polled);
                            })
                            .exceptionallyCompose(error -> {
                                if (isPartitionNotOwned(error)) {
                                    routingState.invalidateAssignment(groupKey);
                                }
                                return CompletableFuture.failedFuture(error);
                            });
                });
    }

    private CompletableFuture<Void> ensureFreshAssignment(
            StreamId streamId,
            TopicId topicId,
            Consumer consumer,
            ClientRoutingState.GroupKey groupKey,
            long deadline,
            CallCancellation cancellation,
            AsyncTcpConnection.TransientFailoverState state) {
        var cached = routingState.assignment(groupKey);
        // As in the Rust SDK, an empty assignment is synced again on every poll:
        // a member gets its partitions only as each one installs the new owner.
        if (cached.isPresent()
                && !cached.get().partitions().isEmpty()
                && System.nanoTime() - cached.get().syncedAtNanos() < ROUTING_CACHE_REFRESH.toNanos()) {
            return CompletableFuture.completedFuture(null);
        }
        return syncAssignment(streamId, topicId, consumer, groupKey, deadline, cancellation, state);
    }

    private CompletableFuture<Void> syncAssignment(
            StreamId streamId,
            TopicId topicId,
            Consumer consumer,
            ClientRoutingState.GroupKey groupKey,
            long deadline,
            CallCancellation cancellation,
            AsyncTcpConnection.TransientFailoverState state) {
        RuntimeException failure = cancellation.failure(state);
        if (failure != null) {
            return CompletableFuture.failedFuture(failure);
        }
        if (deadline <= System.nanoTime()) {
            return CompletableFuture.failedFuture(
                    new IggyServerException(IggyErrorCode.TRANSIENT_NOT_ACCEPTED.getCode()));
        }
        var owner = pollRouter.sessionOwner();
        long generation = owner.generation();
        var synced =
                consumerGroupsClient.syncConsumerGroup(streamId, topicId, consumer.id(), deadline, state.nextHistory());
        cancellation.track(synced);
        return synced.thenCompose(assignment -> {
            // Session invalidation and assignment publication cannot cross this ownership check.
            synchronized (owner) {
                if (state.signedOut()) {
                    return CompletableFuture.failedFuture(state.lineageEnded(null));
                }
                if (owner.generation() == generation) {
                    if (assignment.isEmpty()) {
                        routingState.invalidateAssignment(groupKey);
                    } else {
                        routingState.setAssignment(
                                groupKey,
                                assignment.get().generation(),
                                assignment.get().partitions(),
                                System.nanoTime());
                    }
                    return CompletableFuture.completedFuture(null);
                }
            }
            // Recovery keeps the caller lineage, but group membership belongs to its replacement session.
            return syncAssignment(streamId, topicId, consumer, groupKey, deadline, cancellation, state);
        });
    }

    private static boolean isPartitionNotOwned(Throwable error) {
        return unwrapCompletion(error) instanceof IggyServerException serverError
                && serverError.getRawErrorCode() == PARTITION_NOT_OWNED_ERROR_CODE;
    }

    private static Throwable unwrapCompletion(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    }

    private static PolledMessages emptyPolledMessages() {
        return new PolledMessages(0L, BigInteger.ZERO, 0L, List.of(), PartitionContext.EMPTY);
    }

    private CompletableFuture<Partitioning> resolvePartitioning(
            StreamId streamId,
            TopicId topicId,
            Partitioning partitioning,
            long deadline,
            CallCancellation cancellation,
            AsyncTcpConnection.TransientFailoverState state) {
        var count = pollRouter.partitionCount(streamId, topicId, deadline, state.nextHistory());
        cancellation.track(count);
        return count.thenCompose(partitionsCount -> switch (partitioning.kind()) {
            case Balanced -> balancedPartition(streamId, topicId, partitionsCount, deadline, cancellation);
            case MessagesKey ->
                CompletableFuture.completedFuture(
                        Partitioning.partitionId(XxHash32.hashUnsigned(partitioning.value()) % partitionsCount));
            case PartitionId -> CompletableFuture.completedFuture(partitioning);
        });
    }

    /** The next balanced partition of the topic, among the partitions that the rack of the client prefers. */
    private CompletableFuture<Partitioning> balancedPartition(
            StreamId streamId, TopicId topicId, long partitionsCount, long deadline, CallCancellation cancellation) {
        CompletableFuture<List<Long>> preferred;
        if (pollRouter.racks().hasRack()) {
            ByteBuf topic = toBytes(streamId);
            writeAndRelease(topic, toBytes(topicId));
            preferred = pollRouter.racks().balancedPartitions(PollPayloads.takeBytes(topic), partitionsCount, deadline);
        } else {
            preferred = CompletableFuture.completedFuture(List.of());
        }
        cancellation.track(preferred);
        return preferred.thenApply(partitions -> Partitioning.partitionId(routingState.nextBalancedPartition(
                ClientRoutingState.topicKey(streamId, topicId), partitionsCount, partitions)));
    }

    private static final class CallCancellation {
        private boolean cancelled;
        private CompletableFuture<?> active;

        RuntimeException failure(AsyncTcpConnection.TransientFailoverState state) {
            if (state.signedOut()) {
                return state.lineageEnded(null);
            }
            return isCancelled() ? new CancellationException() : null;
        }

        synchronized boolean isCancelled() {
            return cancelled;
        }

        synchronized void track(CompletableFuture<?> poll) {
            active = poll;
            if (cancelled) {
                poll.cancel(false);
            }
        }

        synchronized void cancel() {
            cancelled = true;
            if (active != null) {
                active.cancel(false);
            }
        }
    }
}
