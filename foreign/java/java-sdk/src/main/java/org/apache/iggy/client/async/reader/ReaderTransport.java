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

import io.netty.buffer.Unpooled;
import org.apache.iggy.consumergroup.ConsumerGroupAssignment;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.message.DecodeFailure;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.message.FetchedMessages;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.serde.BytesDeserializer;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * The requests that a {@link PartitionReader} sends for one stream, topic and consumer. The clients of the SDK
 * implement it, an application does not call it: {@code AsyncIggyTcpClient#reader} reads the partitions of one
 * primary with one request.
 */
public interface ReaderTransport {

    /** Whether the consumer is a consumer group, whose member reads its assignment. */
    boolean group();

    /**
     * Groups {@code partitions} so that each group can be read with one {@link #read} request, in the order of
     * {@code partitions}.
     */
    CompletableFuture<List<List<Long>>> groups(List<Long> partitions);

    /**
     * A value that changes when the nodes that read the partitions may have changed since the last {@link #groups},
     * so the reader groups its partitions again. Constant for a transport whose groups follow only the primaries.
     */
    default long destinationsGeneration() {
        return 0;
    }

    /**
     * Reads the partitions of one group, each from its strategy, an {@link org.apache.iggy.message.PollingKind#Offset}
     * or a {@link org.apache.iggy.message.PollingKind#Next}. A partition without a section was not read.
     */
    CompletableFuture<List<FetchedMessages>> read(
            Map<Long, PollingStrategy> targets, long count, boolean commit, DeferredPollOptions options);

    /**
     * Reads and decodes the partitions of one group on {@code decodeExecutor}. TCP transports override this to decode
     * straight from the wire buffer without copying each section's records into an intermediate byte array.
     */
    default CompletableFuture<List<DecodedSection>> readDecoded(
            Map<Long, PollingStrategy> targets,
            long count,
            boolean commit,
            DeferredPollOptions options,
            Executor decodeExecutor) {
        CompletableFuture<List<FetchedMessages>> raw = read(targets, count, commit, options);
        CompletableFuture<List<DecodedSection>> result = new CompletableFuture<>();
        result.whenComplete((sections, error) -> {
            if (result.isCancelled()) {
                raw.cancel(false);
            }
        });
        raw.whenComplete((sections, error) -> {
            if (error != null) {
                result.completeExceptionally(error);
            } else if (!result.isDone()) {
                try {
                    result.complete(sections.stream().map(DecodedSection::from).toList());
                } catch (RuntimeException | Error decodeError) {
                    result.completeExceptionally(decodeError);
                }
            }
        });
        return result;
    }

    /**
     * Polls {@code partition} from {@code strategy} of any kind, without a store. A fetch takes only an offset or the
     * next offset, so the reader finds the offset of a timestamp or of the last messages with this poll first.
     */
    CompletableFuture<PolledMessages> poll(
            long partition, PollingStrategy strategy, long count, DeferredPollOptions options);

    /**
     * Polls {@code partition} as {@link #poll} does, but reads only the context of the reply. It decodes no message, so
     * a message that does not decode cannot fail it.
     */
    CompletableFuture<PartitionContext> pollContext(
            long partition, PollingStrategy strategy, long count, DeferredPollOptions options);

    /**
     * Stores {@code offset} of {@code partition} under the history of {@code context}. An empty context, also of a
     * delete, takes the context of the partition route: its incarnation, owner 0 and metadata op. Another context with
     * incarnation 0 takes only the incarnation of the route.
     */
    CompletableFuture<Void> store(long partition, BigInteger offset, PartitionContext context);

    CompletableFuture<Void> delete(long partition, PartitionContext context);

    /**
     * The highest metadata op that the replies of the client reported as committed: the reply that bound its session
     * and every reply of a replicated metadata command. A write without a context names it as its minimum metadata op.
     */
    BigInteger metadataWatermark();

    /** The offset that the server holds for {@code partition}. */
    CompletableFuture<Optional<ConsumerOffsetInfo>> storedOffset(long partition);

    /** Joins the consumer group. */
    CompletableFuture<Void> join();

    /** The current assignment of this member, or empty when it is not a member. */
    CompletableFuture<Optional<ConsumerGroupAssignment>> assignment();

    /** Leaves the consumer group. */
    CompletableFuture<Void> leave();

    /** Lets the client forget a read whose outcome the reader repairs by itself. */
    CompletableFuture<Void> abandon(long operationId);

    /** Completes once no committing read of the client that was cancelled after its send still waits for its reply. */
    CompletableFuture<Void> cancelledReadsSettled();

    /** Abandons the committing reads of this transport whose outcome stayed unknown, so their partitions take stores. */
    CompletableFuture<Void> abandonLost();

    /**
     * The lookups of an {@link IggyGeoConsumer} through the client of this transport. Empty for a transport that cannot
     * serve one, which the build of a geo consumer refuses.
     */
    default Optional<TopicDirectory> directory() {
        return Optional.empty();
    }

    /** One decoded section of a fetch reply. */
    record DecodedSection(
            long partitionId,
            long status,
            BigInteger currentOffset,
            long count,
            PartitionContext context,
            BigInteger nextOffset,
            List<Message> messages,
            Optional<DecodeFailure> decodeFailure,
            OptionalLong recoveryOperationId) {

        public Optional<IggyOperationException> recoveryError() {
            return recoveryOperationId.isPresent()
                    ? Optional.of(new IggyOperationException(
                            IggyErrorCode.FETCH_PROGRESS_UNCERTAIN, recoveryOperationId.getAsLong()))
                    : Optional.empty();
        }

        public static DecodedSection from(FetchedMessages section) {
            if (section.status() != FetchedMessages.STATUS_OK
                    || section.recoveryOperationId().isPresent()
                    || section.records().length == 0) {
                return new DecodedSection(
                        section.partitionId(),
                        section.status(),
                        section.currentOffset(),
                        section.count(),
                        section.context(),
                        section.nextOffset(),
                        List.of(),
                        Optional.empty(),
                        section.recoveryOperationId());
            }
            int capacity = (int) Math.min(Math.max(0, section.count()), section.records().length / MessageHeader.SIZE);
            List<Message> messages = new ArrayList<>(capacity);
            Optional<DecodeFailure> malformed =
                    BytesDeserializer.readMessagesUntilMalformed(Unpooled.wrappedBuffer(section.records()), messages);
            return new DecodedSection(
                    section.partitionId(),
                    section.status(),
                    section.currentOffset(),
                    section.count(),
                    section.context(),
                    section.nextOffset(),
                    messages,
                    malformed,
                    section.recoveryOperationId());
        }
    }
}
