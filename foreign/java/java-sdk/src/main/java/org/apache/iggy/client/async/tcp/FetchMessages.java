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
import io.netty.util.IllegalReferenceCountException;
import org.apache.iggy.client.async.reader.ReaderTransport;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.client.async.tcp.vsr.VsrHeaders;
import org.apache.iggy.client.async.tcp.vsr.VsrResponseHandler;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.message.CommitErrorScope;
import org.apache.iggy.message.DecodeFailure;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.PollingKind;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.BytesDeserializer;
import org.apache.iggy.serde.BytesSerializer;
import org.apache.iggy.serde.CommandCode;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * One fetch (code 109) over the partitions of one readiness group, sent to the primary of its first partition. Each
 * target carries its own fence, so the request header carries none. A target whose strategy has no context takes the
 * context of its current route, as a deferred poll does. NOT_PRIMARY of the request does not say which partition moved,
 * so it marks the routes of all targets moved, and a NOT_PRIMARY section marks the route of its partition moved. The
 * next readiness grouping then looks them up again.
 *
 * <p>A client in a rack sends a fetch of a consumer, not a group, that stores no offset and starts at no stored one to
 * the in-sync replica in its rack that reads every target, as FetchMessagesFromReplica (code 111). A section that the
 * replica refuses makes that partition read from its primary for a while, and leaves its route. A failed read there, a
 * read that it never answered, or a link to the replica that is not open, sends the fetch to the primary within the
 * same deadline, and makes the replica read from the primaries for a while unless the session failed the read or it
 * began too close to the deadline. A refusal of the topic or of the user pauses only the partitions of the fetch. Such
 * a fetch gives a target without a context the context of its route also once the route went idle, see {@link
 * RackRouting#readsInRack}.
 */
final class FetchMessages {
    static final int MAX_PARTITIONS_PER_REQUEST = 1000;
    static final long MAX_PARTITION_ID = 0xFFFF_FFFFL;
    // The wait, the request timeout, min_count, count, max_bytes, auto_commit and the target count, which follow the
    // consumer, stream and topic.
    static final int LIMITS_BYTES = 2 * Long.BYTES + 4 * Integer.BYTES + Byte.BYTES;
    // A partition id, the kind and value of a polling strategy, max_bytes, then the incarnation and owner generation of
    // the fence of the partition.
    static final int TARGET_BYTES = 2 * Integer.BYTES + Byte.BYTES + 3 * Long.BYTES;
    // From the wait, which opens the limits.
    static final int MIN_COUNT_OFFSET = 2 * Long.BYTES;
    static final int COUNT_OFFSET = MIN_COUNT_OFFSET + Integer.BYTES;
    static final int MAX_BYTES_OFFSET = COUNT_OFFSET + Integer.BYTES;
    static final int AUTO_COMMIT_OFFSET = MAX_BYTES_OFFSET + Integer.BYTES;
    static final int TARGETS_COUNT_OFFSET = AUTO_COMMIT_OFFSET + Byte.BYTES;
    // From the start of a target.
    static final int STRATEGY_KIND_OFFSET = Integer.BYTES;
    static final int TARGET_MAX_BYTES_OFFSET = STRATEGY_KIND_OFFSET + Byte.BYTES + Long.BYTES;
    static final int INCARNATION_OFFSET = TARGET_MAX_BYTES_OFFSET + Integer.BYTES;
    private static final int FETCH_SECTIONS_COUNT_BYTES = Integer.BYTES;
    private static final int FETCH_SECTION_BYTES = 4 * Integer.BYTES + 2 * Long.BYTES + PartitionContext.ENCODED_SIZE;

    private FetchMessages() {}

    /**
     * Fetches {@code targets}, in their order, and returns the sections of the reply in its order. Cancelling the
     * returned future cancels the route lookups or the fetch.
     *
     * @param consumer the encoded consumer
     * @param topic    the encoded stream and topic identifiers
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    static CompletableFuture<List<FetchedMessages>> start(
            PollRouter router,
            byte[] consumer,
            byte[] topic,
            Map<Long, PollingStrategy> targets,
            long count,
            boolean autoCommit,
            DeferredPollOptions options,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state) {
        List<Long> partitions = List.copyOf(targets.keySet());
        ByteBuf payload = payload(consumer, topic, targets, count, autoCommit, options);
        AtomicBoolean fromReplica = new AtomicBoolean();
        CompletableFuture<ByteBuf> reply = send(router, payload, topic, partitions, deadline, state, fromReplica);
        return TcpConnectionSupport.mapResponse(reply, body -> {
            try {
                List<FetchedMessages> sections = attachRecovery(BytesDeserializer.readFetchedMessages(body), state);
                if (!fromReplica.get()) {
                    markMoved(router, topic, sections);
                }
                return sections;
            } finally {
                body.release();
            }
        });
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    static CompletableFuture<List<ReaderTransport.DecodedSection>> startDecoded(
            PollRouter router,
            byte[] consumer,
            byte[] topic,
            Map<Long, PollingStrategy> targets,
            long count,
            boolean autoCommit,
            DeferredPollOptions options,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state,
            Executor decodeExecutor) {
        List<Long> partitions = List.copyOf(targets.keySet());
        ByteBuf payload = payload(consumer, topic, targets, count, autoCommit, options);
        AtomicBoolean fromReplica = new AtomicBoolean();
        CompletableFuture<ByteBuf> reply = send(router, payload, topic, partitions, deadline, state, fromReplica);
        CompletableFuture<List<ReaderTransport.DecodedSection>> result = new CompletableFuture<>();
        result.whenComplete((sections, error) -> {
            if (result.isCancelled()) {
                reply.cancel(false);
            }
        });
        reply.whenComplete((body, error) ->
                dispatchDecodedReply(router, topic, state, decodeExecutor, result, body, error, fromReplica.get()));
        return result;
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    static void dispatchDecodedReply(
            PollRouter router,
            byte[] topic,
            AsyncTcpConnection.TransientFailoverState state,
            Executor decodeExecutor,
            CompletableFuture<List<ReaderTransport.DecodedSection>> result,
            ByteBuf body,
            Throwable error,
            boolean fromReplica) {
        if (error != null) {
            try {
                decodeExecutor.execute(() -> result.completeExceptionally(error));
            } catch (RejectedExecutionException rejected) {
                result.completeExceptionally(error);
            }
            return;
        }
        if (result.isDone()) {
            body.release();
            return;
        }
        Runnable decodeTask = () -> decodeFetchedBody(router, topic, state, result, body, fromReplica);
        try {
            decodeExecutor.execute(decodeTask);
        } catch (RejectedExecutionException rejected) {
            body.release();
            result.completeExceptionally(rejected);
        }
    }

    private static void decodeFetchedBody(
            PollRouter router,
            byte[] topic,
            AsyncTcpConnection.TransientFailoverState state,
            CompletableFuture<List<ReaderTransport.DecodedSection>> result,
            ByteBuf body,
            boolean fromReplica) {
        try {
            if (result.isDone()) {
                return;
            }
            OptionalLong recoveryOp = state.ticket() != null && state.ticket().commitsOnRead()
                    ? OptionalLong.of(state.ticket().operationId())
                    : OptionalLong.empty();
            List<ReaderTransport.DecodedSection> sections = readDecodedFetchedMessages(body, recoveryOp);
            if (!fromReplica) {
                markMovedDecoded(router, topic, sections);
            }
            result.complete(sections);
        } catch (RuntimeException | Error decodeError) {
            result.completeExceptionally(decodeError);
        } finally {
            body.release();
        }
    }

    /**
     * Settles an attempt of a poll or fetch that stores the offsets that it reads. A refusal that proves nothing stored
     * frees its partitions, any other failure retains them blocked until an abandon, and a fetch reply retains the
     * targets of its uncertain sections.
     */
    static RuntimeException completeAttempt(
            VsrExchange exchange, ByteBuf response, Throwable error, boolean failedByLink, boolean unsentWriteFailure) {
        AsyncTcpConnection.TransientFailoverState state = exchange.failoverState();
        if (state.ticket() == null || !state.ticket().commitsOnRead()) {
            return null;
        }
        IggyServerException refusal = TcpConnectionSupport.findServerError(error);
        if (error != null) {
            if (unsentWriteFailure
                    || (!failedByLink
                            && refusal != null
                            && CommitErrorScope.REQUEST.provesNothingStored(refusal.getRawErrorCode()))) {
                state.ticket().settleSent(false);
                return null;
            }
            return state.retainTicket();
        }
        if (exchange.commandCode() != CommandCode.Messages.FETCH_MESSAGES.getValue()) {
            state.ticket().settleFetch(List.of());
            return null;
        }
        try {
            classifyReply(state, response);
            return null;
        } catch (RuntimeException malformed) {
            return state.retainTicket();
        }
    }

    static void classifyReply(AsyncTcpConnection.TransientFailoverState state, ByteBuf body) {
        List<FetchSectionStatus> sections = readFetchSectionStatuses(body.duplicate());
        var requested = new HashSet<Long>();
        state.lanes().forEach(lane -> requested.add(lane.partition()));
        List<Long> uncertain = new ArrayList<>();
        for (FetchSectionStatus section : sections) {
            if (!requested.remove(section.partitionId())) {
                throw new IggyInvalidArgumentException("Fetch reply contains an unexpected or duplicate partition");
            }
            if (section.status() != FetchedMessages.STATUS_OK
                    && !CommitErrorScope.SECTION.provesNothingStored(section.status())) {
                uncertain.add(section.partitionId());
            }
        }
        state.ticket().settleFetch(uncertain);
    }

    static List<ReaderTransport.DecodedSection> readDecodedFetchedMessages(
            ByteBuf response, OptionalLong recoveryOperationId) {
        int sectionsCount = readFetchSectionsCount(response);
        int tableBytes = sectionsCount * FETCH_SECTION_BYTES;
        ByteBuf records = response.duplicate().skipBytes(tableBytes);
        List<ReaderTransport.DecodedSection> sections = new ArrayList<>(sectionsCount);
        for (int section = 0; section < sectionsCount; section++) {
            sections.add(readDecodedFetchSection(response, records, recoveryOperationId));
        }
        if (records.isReadable()) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + records.readableBytes() + " bytes past its sections");
        }
        response.skipBytes(response.readableBytes());
        return sections;
    }

    static List<FetchSectionStatus> readFetchSectionStatuses(ByteBuf response) {
        int sectionsCount = readFetchSectionsCount(response);
        long remainingRecords = response.readableBytes() - (long) sectionsCount * FETCH_SECTION_BYTES;
        List<FetchSectionStatus> sections = new ArrayList<>(sectionsCount);
        for (int section = 0; section < sectionsCount; section++) {
            var partitionId = response.readUnsignedIntLE();
            var status = response.readUnsignedIntLE();
            // Skip currentOffset (8), messagesCount (4), context (24), nextOffset (8).
            response.skipBytes(Long.BYTES + Integer.BYTES + PartitionContext.ENCODED_SIZE + Long.BYTES);
            var recordsLength = response.readUnsignedIntLE();
            validateFetchSectionRecords(partitionId, status, recordsLength, remainingRecords);
            remainingRecords -= recordsLength;
            sections.add(new FetchSectionStatus(partitionId, status));
        }
        if (remainingRecords != 0) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + remainingRecords + " bytes past its sections");
        }
        response.skipBytes(response.readableBytes());
        return sections;
    }

    private static int readFetchSectionsCount(ByteBuf response) {
        if (response.readableBytes() < FETCH_SECTIONS_COUNT_BYTES) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + response.readableBytes() + " bytes, too few for its count");
        }
        long sectionsCount = response.readUnsignedIntLE();
        if (sectionsCount > MAX_PARTITIONS_PER_REQUEST) {
            throw new IggyMalformedResponseException(
                    "fetch reply has " + sectionsCount + " sections, more than a request has targets");
        }
        int tableBytes = (int) sectionsCount * FETCH_SECTION_BYTES;
        if (response.readableBytes() < tableBytes) {
            throw new IggyMalformedResponseException("fetch reply ends inside its section table");
        }
        return (int) sectionsCount;
    }

    private static ReaderTransport.DecodedSection readDecodedFetchSection(
            ByteBuf response, ByteBuf records, OptionalLong recoveryOperationId) {
        var partitionId = response.readUnsignedIntLE();
        var status = response.readUnsignedIntLE();
        var currentOffset = unsignedLong(response.readLongLE());
        var messagesCount = response.readUnsignedIntLE();
        var context = new PartitionContext(
                unsignedLong(response.readLongLE()),
                unsignedLong(response.readLongLE()),
                unsignedLong(response.readLongLE()));
        var nextOffset = unsignedLong(response.readLongLE());
        var recordsLength = response.readUnsignedIntLE();
        validateFetchSectionRecords(partitionId, status, recordsLength, records.readableBytes());
        ByteBuf slice = records.readSlice((int) recordsLength);
        OptionalLong sectionRecovery = sectionRecovery(status, recoveryOperationId);
        List<Message> messages = List.of();
        Optional<DecodeFailure> malformed = Optional.empty();
        if (status == FetchedMessages.STATUS_OK && sectionRecovery.isEmpty() && recordsLength > 0) {
            int capacity = (int) Math.min(Math.max(0, messagesCount), recordsLength / MessageHeader.SIZE);
            messages = new ArrayList<>(capacity);
            malformed = BytesDeserializer.readMessagesUntilMalformed(slice, messages);
        }
        return new ReaderTransport.DecodedSection(
                partitionId,
                status,
                currentOffset,
                messagesCount,
                context,
                nextOffset,
                messages,
                malformed,
                sectionRecovery);
    }

    private static void validateFetchSectionRecords(
            long partitionId, long status, long recordsLength, long remainingRecords) {
        if (status != FetchedMessages.STATUS_OK && recordsLength != 0) {
            throw new IggyMalformedResponseException(
                    "fetch section of partition " + partitionId + " has status " + status + " and records");
        }
        if (recordsLength > remainingRecords) {
            throw new IggyMalformedResponseException(
                    "fetch section records of partition " + partitionId + " run past the reply");
        }
    }

    private static OptionalLong sectionRecovery(long status, OptionalLong recoveryOperationId) {
        return recoveryOperationId.isPresent()
                        && status != FetchedMessages.STATUS_OK
                        && !CommitErrorScope.SECTION.provesNothingStored(status)
                ? recoveryOperationId
                : OptionalLong.empty();
    }

    private static BigInteger unsignedLong(long value) {
        if (value >= 0) {
            return BigInteger.valueOf(value);
        }
        return new BigInteger(1, new byte[] {
            (byte) (value >>> 56),
            (byte) (value >>> 48),
            (byte) (value >>> 40),
            (byte) (value >>> 32),
            (byte) (value >>> 24),
            (byte) (value >>> 16),
            (byte) (value >>> 8),
            (byte) value
        });
    }

    private static List<FetchedMessages> attachRecovery(
            List<FetchedMessages> sections, AsyncTcpConnection.TransientFailoverState state) {
        if (state.ticket() == null || !state.ticket().commitsOnRead()) {
            return sections;
        }
        return sections.stream()
                .map(section -> section.status() != FetchedMessages.STATUS_OK
                                && !CommitErrorScope.SECTION.provesNothingStored(section.status())
                        ? new FetchedMessages(
                                section.partitionId(),
                                section.status(),
                                section.currentOffset(),
                                section.count(),
                                section.context(),
                                section.nextOffset(),
                                section.records(),
                                OptionalLong.of(state.ticket().operationId()))
                        : section)
                .toList();
    }

    /**
     * Refuses what the server refuses in a fetch request that the typed call encodes, before any lookup. The partition
     * ids of {@code targets} are checked by the caller.
     */
    static void validate(Map<Long, PollingStrategy> targets, long count, DeferredPollOptions options) {
        if (targets.isEmpty() || targets.size() > FetchMessages.MAX_PARTITIONS_PER_REQUEST) {
            throw new IggyInvalidArgumentException("A fetch needs 1 to " + FetchMessages.MAX_PARTITIONS_PER_REQUEST
                    + " partitions, not " + targets.size());
        }
        for (PollingStrategy strategy : targets.values()) {
            if (strategy.kind() != PollingKind.Offset && strategy.kind() != PollingKind.Next) {
                throw new IggyInvalidArgumentException(
                        "A fetch starts at an offset or at the next offset, not at " + strategy.kind());
            }
        }
        options.validate(count);
        if (!canStart(options)) {
            throw new IggyInvalidArgumentException("Fetch requestTimeout " + options.requestTimeout()
                    + " must exceed the reply margin " + DeferredPollOptions.REPLY_MARGIN + " and cover maxWait "
                    + options.maxWait() + " plus that margin");
        }
    }

    /** Whether {@code code} is a fetch, from a primary or from a replica, which share their body and reply. */
    static boolean isFetch(int code) {
        return code == CommandCode.Messages.FETCH_MESSAGES.getValue()
                || code == CommandCode.Messages.FETCH_MESSAGES_FROM_REPLICA.getValue();
    }

    /** A fresh fetch needs time for routing before the mandatory server reply margin. */
    static boolean canStart(DeferredPollOptions options) {
        return options.requestTimeout().compareTo(DeferredPollOptions.REPLY_MARGIN) > 0 && keepsReplyMargin(options);
    }

    /**
     * Whether the request timeout leaves the reply margin after the wait. Unlike a deferred poll, a fetch needs the
     * margin also for a zero wait, because the server ends its reads before the request timeout.
     */
    static boolean keepsReplyMargin(DeferredPollOptions options) {
        return options.requestTimeout().compareTo(options.maxWait().plus(DeferredPollOptions.REPLY_MARGIN)) >= 0;
    }

    /**
     * Sends one fetch over {@code partitions} to the primary of the first one, or to a replica in the rack of the
     * client. A NOT_PRIMARY failure of the primary marks the routes of all of them moved before the returned future
     * fails.
     *
     * @param topic the encoded stream and topic identifiers
     * @param fromReplica set before the returned future completes with a reply of a replica, whose refused sections
     *     say nothing of the routes
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    static CompletableFuture<ByteBuf> send(
            PollRouter router,
            ByteBuf payload,
            byte[] topic,
            List<Long> partitions,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state,
            AtomicBoolean fromReplica) {
        int first = PollPayloads.waitParameters(payload, payload.readerIndex()) + LIMITS_BYTES;
        List<Long> unfenced = unfencedPartitions(payload, first);
        if (unfenced.isEmpty()) {
            return sendResolved(router, payload, topic, partitions, deadline, state, fromReplica);
        }
        CompletableFuture<ByteBuf> result = new CompletableFuture<>();
        boolean inRack = router.racks().readsInRack(payload, topic, partitions);
        CompletableFuture<Map<Long, PartitionContext>> routed =
                router.withRoutes(topic, unfenced, deadline, state, inRack, FetchMessages::contexts);
        AtomicReference<CompletableFuture<?>> step = new AtomicReference<>(routed);
        result.whenComplete((body, error) -> {
            if (result.isCancelled()) {
                step.get().cancel(false);
            }
        });
        routed.whenComplete((contexts, error) -> {
            if (error != null || result.isDone()) {
                payload.release();
                if (error != null) {
                    result.completeExceptionally(PollPayloads.unwrap(error));
                }
                return;
            }
            applyContexts(payload, first, contexts);
            relay(sendResolved(router, payload, topic, partitions, deadline, state, fromReplica), result, step);
        });
        return result;
    }

    /**
     * Whether a replica may serve the fetch whose body is {@code payload}: one of a consumer, not a group, that stores
     * no offset and starts at no stored one. Only the primary holds the stored offsets and the ownership of a group.
     */
    static boolean readsOnReplicas(ByteBuf payload) {
        if (payload.getUnsignedByte(payload.readerIndex()) != Consumer.Kind.Consumer.asCode()) {
            return false;
        }
        int limits = PollPayloads.waitParameters(payload, payload.readerIndex());
        if (payload.getUnsignedByte(limits + AUTO_COMMIT_OFFSET) != 0) {
            return false;
        }
        for (int target = limits + LIMITS_BYTES; target < payload.writerIndex(); target += TARGET_BYTES) {
            if (payload.getUnsignedByte(target + STRATEGY_KIND_OFFSET) == PollingKind.Next.asCode()) {
                return false;
            }
        }
        return true;
    }

    /**
     * The partitions of the sections of a fetch reply that refuse their partition, in reply order. Reads the section
     * table only, without copying records.
     *
     * @throws IggyMalformedResponseException if {@code body} is not a whole fetch reply
     */
    static List<Long> refusedSections(ByteBuf body) {
        ByteBuf fields = body.duplicate();
        if (fields.readableBytes() < BytesDeserializer.FETCH_SECTIONS_COUNT_BYTES) {
            throw new IggyMalformedResponseException("Fetch reply has no section count");
        }
        long count = fields.readUnsignedIntLE();
        long table = count * BytesDeserializer.FETCH_SECTION_BYTES;
        if (count > MAX_PARTITIONS_PER_REQUEST || fields.readableBytes() < table) {
            throw new IggyMalformedResponseException("Fetch reply ends inside its section table");
        }
        List<Long> refused = new ArrayList<>();
        long records = 0;
        int end = fields.readerIndex() + (int) table;
        for (int section = fields.readerIndex(); section < end; section += BytesDeserializer.FETCH_SECTION_BYTES) {
            long length = fields.getUnsignedIntLE(section + BytesDeserializer.FETCH_SECTION_BYTES - Integer.BYTES);
            if (fields.getUnsignedIntLE(section + Integer.BYTES) != FetchedMessages.STATUS_OK) {
                if (length != 0) {
                    throw new IggyMalformedResponseException("Fetch reply has records in a refused section");
                }
                refused.add(fields.getUnsignedIntLE(section));
            }
            records += length;
        }
        if (records != fields.readableBytes() - table) {
            throw new IggyMalformedResponseException("Fetch reply records do not fill the reply");
        }
        return refused;
    }

    private static List<Long> unfencedPartitions(ByteBuf payload, int first) {
        List<Long> unfenced = new ArrayList<>();
        for (int target = first; target < payload.writerIndex(); target += TARGET_BYTES) {
            if (payload.getLongLE(target + INCARNATION_OFFSET) == 0) {
                unfenced.add(payload.getUnsignedIntLE(target));
            }
        }
        return unfenced;
    }

    private static void applyContexts(ByteBuf payload, int first, Map<Long, PartitionContext> contexts) {
        for (int target = first; target < payload.writerIndex(); target += TARGET_BYTES) {
            if (payload.getLongLE(target + INCARNATION_OFFSET) == 0) {
                PartitionContext context = contexts.get(payload.getUnsignedIntLE(target));
                payload.setLongLE(
                        target + INCARNATION_OFFSET, context.incarnation().longValue());
                if (payload.getLongLE(target + INCARNATION_OFFSET + Long.BYTES) == 0) {
                    payload.setLongLE(
                            target + INCARNATION_OFFSET + Long.BYTES,
                            context.ownerGeneration().longValue());
                }
            }
        }
    }

    /** The context of each of {@code routes}, which a fetch stamps on a target whose strategy has none. */
    private static Map<Long, PartitionContext> contexts(Map<Long, PollRouter.Route> routes) {
        Map<Long, PartitionContext> contexts = new HashMap<>();
        routes.forEach((partition, route) -> contexts.put(partition, route.context()));
        return contexts;
    }

    /**
     * Sends the fenced fetch to a replica in the rack of the client when one reads every target, and to the primary
     * otherwise or after the replica failed. Both hold the one deferred slot of the fetch.
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    private static CompletableFuture<ByteBuf> sendResolved(
            PollRouter router,
            ByteBuf payload,
            byte[] topic,
            List<Long> partitions,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state,
            AtomicBoolean fromReplica) {
        if (!router.racks().hasRack() || !readsOnReplicas(payload)) {
            return sendToPrimary(router, payload, topic, partitions, deadline, state, null);
        }
        NearbyRead nearby = new NearbyRead(router.racks(), payload, topic, partitions, deadline, state, fromReplica);
        return sendToPrimary(router, payload, topic, partitions, deadline, state, nearby::start);
    }

    /** Passes the outcome of {@code source} to {@code result}, whose cancel then reaches {@code source}. */
    private static void relay(
            CompletableFuture<ByteBuf> source,
            CompletableFuture<ByteBuf> result,
            AtomicReference<CompletableFuture<?>> step) {
        step.set(source);
        if (result.isDone()) {
            source.cancel(false);
        }
        source.whenComplete((body, failed) -> {
            if (failed != null) {
                result.completeExceptionally(PollPayloads.unwrap(failed));
            } else if (!result.complete(body)) {
                body.release();
            }
        });
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private static CompletableFuture<ByteBuf> sendToPrimary(
            PollRouter router,
            ByteBuf payload,
            byte[] topic,
            List<Long> partitions,
            long deadline,
            AsyncTcpConnection.TransientFailoverState state,
            Supplier<CompletableFuture<ByteBuf>> nearby) {
        CompletableFuture<ByteBuf> reply =
                router.fetchRequest(payload, topic, partitions.get(0), deadline, state, nearby);
        CompletableFuture<ByteBuf> result = new CompletableFuture<>();
        result.whenComplete((body, error) -> {
            if (result.isCancelled()) {
                reply.cancel(false);
            }
        });
        reply.whenComplete((body, error) -> {
            if (error == null) {
                if (!result.complete(body)) {
                    body.release();
                }
                return;
            }
            var refusal = TcpConnectionSupport.findServerError(error);
            if (refusal != null && refusal.getRawErrorCode() == AsyncTcpConnection.NOT_PRIMARY) {
                router.mayHaveMoved(topic, partitions);
            }
            if (refusal instanceof IggyOperationException blocked
                    && blocked.getErrorCode() == IggyErrorCode.LANE_BLOCKED
                    && blocked.getPartitionId().isPresent()) {
                result.completeExceptionally(new IggyOperationException(
                        IggyErrorCode.PARTITION_LANE_BLOCKED,
                        blocked.getOperationId(),
                        blocked.getPartitionId().getAsLong()));
                return;
            }
            result.completeExceptionally(error);
        });
        return result;
    }

    /** Marks the routes of the partitions with a NOT_PRIMARY section moved. */
    static void markMoved(PollRouter router, byte[] topic, List<FetchedMessages> sections) {
        List<Long> moved = null;
        for (FetchedMessages section : sections) {
            if (section.status() == AsyncTcpConnection.NOT_PRIMARY) {
                if (moved == null) {
                    moved = new ArrayList<>();
                }
                moved.add(section.partitionId());
            }
        }
        if (moved != null) {
            router.mayHaveMoved(topic, moved);
        }
    }

    private static void markMovedDecoded(
            PollRouter router, byte[] topic, List<ReaderTransport.DecodedSection> sections) {
        List<Long> moved = null;
        for (ReaderTransport.DecodedSection section : sections) {
            if (section.status() == AsyncTcpConnection.NOT_PRIMARY) {
                if (moved == null) {
                    moved = new ArrayList<>();
                }
                moved.add(section.partitionId());
            }
        }
        if (moved != null) {
            router.mayHaveMoved(topic, moved);
        }
    }

    /**
     * The progress lanes of a fetch whose body is {@code payload}, or none. A fetch that commits or that starts a
     * partition at its next offset takes the progress lane of every target, so it keeps its place among the stores and
     * polls of those partitions. Any other fetch only reads, and takes no lane.
     */
    static List<ConsensusSession.LaneKey> progressLanes(ByteBuf payload) {
        int limits = PollPayloads.waitParameters(payload, payload.readerIndex());
        long targetsCount = payload.getUnsignedIntLE(limits + TARGETS_COUNT_OFFSET);
        int first = limits + LIMITS_BYTES;
        boolean progress = commits(payload);
        List<ConsensusSession.LaneKey> lanes = new ArrayList<>((int) targetsCount);
        for (int target = first; target < first + targetsCount * TARGET_BYTES; target += TARGET_BYTES) {
            progress |= payload.getUnsignedByte(target + STRATEGY_KIND_OFFSET) == PollingKind.Next.asCode();
            lanes.add(new ConsensusSession.LaneKey(
                    payload.getLongLE(target + INCARNATION_OFFSET), payload.getUnsignedIntLE(target), true));
        }
        return progress ? List.copyOf(lanes) : List.of();
    }

    /** Whether the fetch whose body is {@code payload} commits the consumer offset of each partition that it reads. */
    static boolean commits(ByteBuf payload) {
        return payload.getUnsignedByte(PollPayloads.waitParameters(payload, payload.readerIndex()) + AUTO_COMMIT_OFFSET)
                != 0;
    }

    /**
     * Lowers the byte limits of the fetch whose limits start at {@code limits} in {@code frame} until its whole reply
     * fits in {@code maxReplyBody}, the largest reply body that the link reads. The link drops a larger reply, after
     * the server may have committed what it holds.
     *
     * @throws IggyInvalidArgumentException if the section table leaves less than one record of the largest size
     */
    static void fitReply(ByteBuf frame, int limits, long maxReplyBody) {
        long targetsCount = frame.getUnsignedIntLE(limits + TARGETS_COUNT_OFFSET);
        long records = maxReplyBody
                - BytesDeserializer.FETCH_SECTIONS_COUNT_BYTES
                - targetsCount * BytesDeserializer.FETCH_SECTION_BYTES;
        if (records < DeferredPollOptions.MAX_RECORD_SIZE) {
            throw new IggyInvalidArgumentException("A fetch of " + targetsCount
                    + " partitions can get a first message that needs a reply larger than " + maxReplyBody
                    + " bytes, the most that the link reads");
        }
        long maxBytes = Math.min(frame.getUnsignedIntLE(limits + MAX_BYTES_OFFSET), records);
        frame.setIntLE(limits + MAX_BYTES_OFFSET, (int) maxBytes);
        int first = limits + LIMITS_BYTES;
        for (int target = first; target < first + targetsCount * TARGET_BYTES; target += TARGET_BYTES) {
            if (frame.getUnsignedIntLE(target + TARGET_MAX_BYTES_OFFSET) > maxBytes) {
                frame.setIntLE(target + TARGET_MAX_BYTES_OFFSET, (int) maxBytes);
            }
        }
    }

    /**
     * The largest reply body that the fetch in {@code frame} can get: the section count, one table entry per target and
     * the byte limit of the request, or one record of the largest size, which the server returns alone above it.
     */
    static long replyLimit(ByteBuf frame) {
        int limits = PollPayloads.waitParameters(frame, frame.readerIndex() + VsrHeaders.HEADER_SIZE);
        return BytesDeserializer.FETCH_SECTIONS_COUNT_BYTES
                + frame.getUnsignedIntLE(limits + TARGETS_COUNT_OFFSET) * BytesDeserializer.FETCH_SECTION_BYTES
                + Math.max(frame.getUnsignedIntLE(limits + MAX_BYTES_OFFSET), DeferredPollOptions.MAX_RECORD_SIZE);
    }

    /** The largest reply body of the deferred poll in {@code frame}: its byte limit, or one record of the largest size. */
    static long pollReplyLimit(ByteBuf frame) {
        return Math.max(PollPayloads.deferredMaxBytes(frame), DeferredPollOptions.MAX_RECORD_POLL_REPLY_SIZE);
    }

    static void configureResponse(VsrResponseHandler.PendingRequest pending, ByteBuf frame) {
        pending.limitResponseBody(replyLimit(frame));
    }

    static ByteBuf payload(
            byte[] consumer,
            byte[] topic,
            Map<Long, PollingStrategy> targets,
            long count,
            boolean autoCommit,
            DeferredPollOptions options) {
        ByteBuf payload =
                Unpooled.buffer(consumer.length + topic.length + LIMITS_BYTES + targets.size() * TARGET_BYTES);
        payload.writeBytes(consumer)
                .writeBytes(topic)
                .writeLongLE(options.maxWaitMicros())
                .writeLongLE(options.requestTimeoutMicros())
                .writeIntLE((int) options.minCount())
                .writeIntLE((int) count)
                .writeIntLE((int) options.maxBytes())
                .writeByte(autoCommit ? 1 : 0)
                .writeIntLE(targets.size());
        targets.forEach((partition, strategy) -> {
            PartitionContext fence = strategy.context().orElse(PartitionContext.EMPTY);
            ByteBuf encodedStrategy = BytesSerializer.toBytes(strategy);
            try {
                payload.writeIntLE((int) (long) partition)
                        .writeBytes(encodedStrategy)
                        .writeIntLE((int) options.maxBytes())
                        .writeLongLE(fence.incarnation().longValue())
                        .writeLongLE(fence.ownerGeneration().longValue());
            } finally {
                encodedStrategy.release();
            }
        });
        return payload;
    }

    /**
     * The read of a fetch on a replica in the rack of the client, which runs in the deferred slot of the fetch. Its
     * reply is null when the fetch goes on to the primary.
     */
    private static final class NearbyRead {
        private final RackRouting racks;
        private final ByteBuf payload;
        private final byte[] topic;
        private final List<Long> partitions;
        private final long deadline;
        private final AsyncTcpConnection.TransientFailoverState state;
        private final AtomicBoolean fromReplica;
        private final CompletableFuture<ByteBuf> result = new CompletableFuture<>();
        private final AtomicReference<CompletableFuture<?>> step = new AtomicReference<>();
        private long generation;
        private long started;

        @SuppressWarnings("checkstyle:ParameterNumber")
        NearbyRead(
                RackRouting racks,
                ByteBuf payload,
                byte[] topic,
                List<Long> partitions,
                long deadline,
                AsyncTcpConnection.TransientFailoverState state,
                AtomicBoolean fromReplica) {
            this.racks = racks;
            this.payload = payload;
            this.topic = topic;
            this.partitions = partitions;
            this.deadline = deadline;
            this.state = state;
            this.fromReplica = fromReplica;
        }

        CompletableFuture<ByteBuf> start() {
            CompletableFuture<Void> refreshed = racks.refresh(topic, deadline);
            step.set(refreshed);
            result.whenComplete((body, error) -> {
                if (result.isCancelled()) {
                    step.get().cancel(false);
                }
            });
            refreshed.whenComplete((ignored, error) -> afterRefresh());
            return result;
        }

        private void afterRefresh() {
            if (result.isDone()) {
                return;
            }
            if (state.signedOut()) {
                result.completeExceptionally(state.lineageEnded(null));
                return;
            }
            int replica = racks.replicaFor(topic, partitions);
            // A sign-in that the client owes is for the primary path to wait for, and says nothing of the replica.
            if (replica < 0 || !racks.signedIn()) {
                result.complete(null);
                return;
            }
            generation = racks.sessionGeneration();
            ByteBuf copy;
            try {
                copy = payload.retainedDuplicate();
            } catch (IllegalReferenceCountException ended) {
                // The fetch ended, and released its payload, while the caches refreshed.
                result.completeExceptionally(ended);
                return;
            }
            started = System.nanoTime();
            CompletableFuture<ByteBuf> nearby = racks.fetch(replica, copy, deadline, generation, state.nextHistory());
            step.set(nearby);
            if (result.isDone()) {
                nearby.cancel(false);
            }
            nearby.whenComplete((body, failed) -> afterReplica(replica, body, failed));
        }

        private void afterReplica(int replica, ByteBuf body, Throwable failed) {
            if (state.signedOut()) {
                if (body != null) {
                    body.release();
                }
                result.completeExceptionally(state.lineageEnded(failed));
                return;
            }
            Throwable failure = failed == null ? pauseRefused(body) : failed;
            if (failure == null) {
                fromReplica.set(true);
                if (!result.complete(body)) {
                    body.release();
                }
                return;
            }
            if (blamesReplica(failure)) {
                if (RackRouting.refusesTopic(failure)) {
                    racks.pauseRefusedTopic(replica, topic, partitions, failure);
                } else {
                    racks.pauseNode(replica, failure);
                }
            }
            result.complete(null);
        }

        /**
         * Whether the failed read on the replica tells something of it. A session error, and a read under a session
         * that changed meanwhile, tell nothing of it, and the primary path recovers the session or fails as any read
         * does. Neither does a read that began with less than the reply margin before the deadline, nor one that its
         * caller cancelled. A read that the replica took and never answered by the deadline does.
         */
        private boolean blamesReplica(Throwable failure) {
            if (RackRouting.isSessionError(failure)
                    || racks.sessionGeneration() != generation
                    || deadline - DeferredPollOptions.REPLY_MARGIN.toNanos() - started <= 0) {
                return false;
            }
            // The fetch cancels the read once its deadline passed, which a caller who gave up does before it.
            return !result.isCancelled() || System.nanoTime() - deadline >= 0;
        }

        /**
         * Pauses the partitions whose sections the replica refused, or returns the error that a malformed reply is,
         * after it released {@code body}.
         */
        private Throwable pauseRefused(ByteBuf body) {
            List<Long> refused;
            try {
                refused = refusedSections(body);
            } catch (IggyMalformedResponseException malformed) {
                body.release();
                return malformed;
            }
            if (!refused.isEmpty()) {
                racks.pausePartitions(topic, refused);
            }
            return null;
        }
    }

    record FetchSectionStatus(long partitionId, long status) {}
}
