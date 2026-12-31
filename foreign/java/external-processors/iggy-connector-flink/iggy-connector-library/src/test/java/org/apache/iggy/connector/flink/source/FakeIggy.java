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

package org.apache.iggy.connector.flink.source;

import org.apache.iggy.client.async.ConsumerGroupsClient;
import org.apache.iggy.client.async.ConsumerOffsetsClient;
import org.apache.iggy.client.async.MessagesClient;
import org.apache.iggy.client.async.StreamsClient;
import org.apache.iggy.client.async.SystemClient;
import org.apache.iggy.client.async.TopicsClient;
import org.apache.iggy.client.async.reader.GeoTopicFinder;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.consumergroup.ConsumerGroupAssignment;
import org.apache.iggy.consumergroup.ConsumerGroupDetails;
import org.apache.iggy.consumeroffset.ConsumerOffsetInfo;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyOperationException;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PartitioningKind;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.partition.PartitionContext;
import org.apache.iggy.stream.StreamBase;
import org.apache.iggy.stream.StreamDetails;
import org.apache.iggy.stream.StreamOptionKey;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.Page;
import org.apache.iggy.topic.TopicDetails;
import org.apache.iggy.topic.TopicOptionKey;
import org.apache.iggy.topic.TopicType;

import java.lang.reflect.Proxy;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * An Iggy server in memory: streams, topics and consumer groups, and messages and consumer group offsets per
 * partition, enough for the source.
 *
 * <p>It keeps the rules of the server that decide whether a source runs at a parallelism above one. A group's polls
 * and the stores of its own offsets are accepted only on the partitions the server assigned to the member, which it
 * spreads over the members in the order they joined, and the deletes of its own offsets only for those partitions.
 * The external offsets of a group need no membership, only the group, and nothing polls with them. Reading either
 * offset needs neither.
 *
 * <p>Each partition has an incarnation, which a recreation of the partition raises, and a poll or store under the
 * context of another incarnation is refused with {@code HISTORY_UNAVAILABLE}, as the server does.
 */
public final class FakeIggy {

    /** Message timestamps are in microseconds, the first one at this value plus its offset in milliseconds. */
    public static final long FIRST_TIMESTAMP_MICROS = 1_000_000L;

    private final Map<String, FakeStream> streams = new ConcurrentSkipListMap<>();
    private final Set<String> groups = ConcurrentHashMap.newKeySet();
    private final Map<String, List<FakeMessage>> partitions = new ConcurrentHashMap<>();
    private final Map<String, Long> groupOffsets = new ConcurrentHashMap<>();
    private final Map<String, Long> externalOffsets = new ConcurrentHashMap<>();
    private final Map<String, List<Integer>> members = new ConcurrentHashMap<>();
    private final Map<String, Long> firstRetained = new ConcurrentHashMap<>();
    private final Map<String, Long> incarnations = new ConcurrentHashMap<>();
    private final List<Long> abandoned = new CopyOnWriteArrayList<>();
    private final List<String> storeFailures = new CopyOnWriteArrayList<>();
    private volatile long uncertainStore = -1L;
    private volatile long blockingOperation = -1L;
    private final AtomicInteger nextClientId = new AtomicInteger();
    private final List<String> joins = new CopyOnWriteArrayList<>();
    private final List<String> stores = new CopyOnWriteArrayList<>();
    private final List<String> sends = new CopyOnWriteArrayList<>();
    private final List<Partitioning> sentPartitionings = new CopyOnWriteArrayList<>();
    private Function<Partitioning, RuntimeException> sendFailure = ignored -> null;
    private final Map<String, Set<Integer>> pollingClients = new ConcurrentHashMap<>();
    private final Set<Integer> sendingClients = ConcurrentHashMap.newKeySet();
    private final List<String> storeRequests = new CopyOnWriteArrayList<>();
    private final List<String> groupOffsetDeletes = new CopyOnWriteArrayList<>();
    private final List<Runnable> heldStores = new CopyOnWriteArrayList<>();
    private volatile boolean holdStores;
    private volatile String clusterName = "dc-a";
    private volatile Function<String, RuntimeException> pollFailure = ignored -> null;
    private volatile RuntimeException listingFailure;

    public void append(String stream, String topic, int partition, List<String> payloads) {
        for (String payload : payloads) {
            append(stream, topic, partition, payload, Map.of());
        }
    }

    public void append(
            String stream, String topic, int partition, String payload, Map<HeaderKey, HeaderValue> headers) {
        partitions
                .computeIfAbsent(key(stream, topic, partition), ignored -> new CopyOnWriteArrayList<>())
                .add(new FakeMessage(payload.getBytes(StandardCharsets.UTF_8), headers));
    }

    /** Removes the messages before {@code offset}, as retention does. */
    void retainFrom(String stream, String topic, int partition, long offset) {
        firstRetained.put(key(stream, topic, partition), offset);
    }

    /**
     * Deletes the partition and creates it again with {@code payloads}: a new incarnation, without the offsets that
     * the consumers stored in the old one.
     */
    void recreatePartition(String stream, String topic, int partition, List<String> payloads) {
        String key = key(stream, topic, partition);
        incarnations.put(key, incarnations.getOrDefault(key, 1L) + 1);
        partitions.put(
                key,
                new CopyOnWriteArrayList<>(payloads.stream()
                        .map(payload -> new FakeMessage(payload.getBytes(StandardCharsets.UTF_8), Map.of()))
                        .toList()));
        firstRetained.remove(key);
        groupOffsets.remove(key);
        externalOffsets.remove(key);
    }

    /**
     * Makes the next store of an external offset end without a known outcome, as operation {@code operationId}. The
     * client then refuses every later store until the operation is abandoned, as the SDK does.
     */
    void failNextStoreUncertain(long operationId) {
        uncertainStore = operationId;
    }

    /** The operations that the clients abandoned. */
    List<Long> abandoned() {
        return abandoned;
    }

    /** Each store of an external offset that failed, as {@code stream/topic/partition=offset: code}. */
    List<String> storeFailures() {
        return storeFailures;
    }

    /** Drops every member of {@code group} on {@code stream/topic}, as the server does when their sessions end. */
    void dropMembers(String stream, String topic, String group) {
        members.remove(stream + "/" + topic + ":" + group);
    }

    void setClusterName(String name) {
        clusterName = name;
    }

    /** Keeps each store of an external offset unanswered, and unapplied, until {@link #releaseStores()}. */
    void holdStores() {
        holdStores = true;
    }

    /** Applies and answers the held stores, in the order they arrived, and stops holding new ones. */
    void releaseStores() {
        holdStores = false;
        List<Runnable> held = new ArrayList<>(heldStores);
        heldStores.clear();
        held.forEach(Runnable::run);
    }

    /** Each store of an external offset that reached the server, applied or held, as {@code stream/topic/partition=n}. */
    List<String> storeRequests() {
        return storeRequests;
    }

    /** Each delete of an offset that a group stored as itself, as {@code stream/topic/partition}. */
    List<String> groupOffsetDeletes() {
        return groupOffsetDeletes;
    }

    /** The members of {@code group} on {@code stream/topic}, by client. */
    List<Integer> members(String stream, String topic, String group) {
        return members.getOrDefault(stream + "/" + topic + ":" + group, List.of());
    }

    public void createTopic(String stream, String topic, int partitionsCount) {
        createTopicIn(stream, null, topic, TopicType.NORMAL, partitionsCount);
    }

    public void createGeoTopic(String stream, String topic, int partitionsCount) {
        createTopicIn(stream, null, topic, TopicType.GEO, partitionsCount);
    }

    /** Creates the shadow stream of {@code origin} for {@code stream}, with a shadow of {@code topic}. */
    public String createShadow(String origin, String stream, String topic, int partitionsCount) {
        String shadowStream = GeoTopicFinder.shadowStreamName(origin, stream);
        createTopicIn(shadowStream, origin, topic, TopicType.GEO, partitionsCount);
        return shadowStream;
    }

    void createTopicIn(String stream, String shadowOrigin, String topic, TopicType type, int partitionsCount) {
        streams.computeIfAbsent(stream, ignored -> new FakeStream(shadowOrigin, new ConcurrentHashMap<>()))
                .topics()
                .put(topic, new FakeTopic(type, partitionsCount));
    }

    void deleteStream(String stream) {
        streams.remove(stream);
    }

    public void createGroup(String stream, String topic, String group) {
        groups.add(stream + "/" + topic + ":" + group);
    }

    public Optional<Long> groupOffset(String stream, String topic, int partition) {
        return Optional.ofNullable(groupOffsets.get(key(stream, topic, partition)));
    }

    /** Stores the offset that the group stores as itself, as a source of an earlier version did. */
    void storeGroupOffset(String stream, String topic, int partition, long offset) {
        groupOffsets.put(key(stream, topic, partition), offset);
    }

    public Optional<Long> externalOffset(String stream, String topic, int partition) {
        return Optional.ofNullable(externalOffsets.get(key(stream, topic, partition)));
    }

    void storeExternalOffset(String stream, String topic, int partition, long offset) {
        externalOffsets.put(key(stream, topic, partition), offset);
    }

    /** Each store of an external offset, as {@code stream/topic/partition=offset}. */
    public List<String> stores() {
        return stores;
    }

    /** Each join of a consumer group, as {@code stream/topic:group}. */
    List<String> joins() {
        return joins;
    }

    /** Fails the polls of the topics, named {@code stream/topic}, for which {@code failure} returns an error. */
    void failPolls(Function<String, RuntimeException> failure) {
        pollFailure = failure;
    }

    /** Fails each listing of the streams with {@code failure}, or lists them again for null. */
    void failListing(RuntimeException failure) {
        listingFailure = failure;
    }

    static IggyServerException serverError(IggyErrorCode code) {
        return new IggyServerException(code, code.getCode(), code.name(), Optional.empty(), Optional.empty());
    }

    public AsyncIggyTcpClient client() {
        return new Client();
    }

    /** A blocking client that reads streams and sends messages, as the sink does. */
    public IggyTcpClient blockingClient() {
        return new BlockingClient();
    }

    /**
     * The payloads in a partition with the headers of each, as {@code payload} or {@code payload {key=value}}, the
     * values as strings.
     */
    public List<String> messages(String stream, String topic, int partition) {
        List<String> described = new ArrayList<>();
        for (FakeMessage stored : partitions.getOrDefault(key(stream, topic, partition), List.of())) {
            String payload = new String(stored.payload(), StandardCharsets.UTF_8);
            if (stored.headers().isEmpty()) {
                described.add(payload);
            } else {
                Map<String, String> headers = new TreeMap<>();
                stored.headers().forEach((headerKey, value) -> headers.put(headerKey.toString(), value.asString()));
                described.add(payload + " " + headers);
            }
        }
        return described;
    }

    public List<Partitioning> sentPartitionings() {
        return sentPartitionings;
    }

    public void failSends(Function<Partitioning, RuntimeException> failure) {
        sendFailure = failure;
    }

    /** Each send, as {@code stream/topic partitioning count}. */
    public List<String> sends() {
        return sends;
    }

    /** The ids of the clients whose polls each partition, as {@code stream/topic/partition}, accepted. */
    public Map<String, Set<Integer>> pollingClients() {
        return pollingClients;
    }

    /** The ids of the clients that sent messages. */
    public Set<Integer> sendingClients() {
        return sendingClients;
    }

    private Optional<StreamDetails> stream(String name) {
        FakeStream stream = streams.get(name);
        return stream == null ? Optional.empty() : Optional.of(new StreamDetails(streamBase(name, stream), List.of()));
    }

    private Page<StreamBase> streamsPage(NamedPageQuery query) {
        RuntimeException failure = listingFailure;
        if (failure != null) {
            throw failure;
        }
        String filter = query.name().orElse("");
        List<StreamBase> listed = new ArrayList<>();
        streams.forEach((name, stream) -> {
            if (name.contains(filter)) {
                listed.add(streamBase(name, stream));
            }
        });
        return new Page<>(listed, Optional.empty());
    }

    private Optional<TopicDetails> topic(String streamName, String topicName) {
        FakeStream stream = streams.get(streamName);
        FakeTopic topic = stream == null ? null : stream.topics().get(topicName);
        if (topic == null) {
            return Optional.empty();
        }
        List<Partition> partitionList = new ArrayList<>();
        for (long id = 0; id < topic.partitionsCount(); id++) {
            partitionList.add(new Partition(
                    id,
                    BigInteger.ZERO,
                    1L,
                    BigInteger.ZERO,
                    "0",
                    BigInteger.ZERO,
                    PartitionContext.EMPTY,
                    null,
                    null));
        }
        return Optional.of(new TopicDetails(
                1L,
                BigInteger.ZERO,
                topicName,
                "0",
                BigInteger.ZERO,
                (long) topic.partitionsCount(),
                partitionList,
                Map.of(),
                Map.of(
                        TopicOptionKey.TOPIC_TYPE.value(),
                        HeaderValue.fromString(topic.type().value()))));
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private PolledMessages poll(
            int clientId,
            StreamId stream,
            TopicId topic,
            Optional<Long> partition,
            Consumer consumer,
            PollingStrategy strategy,
            long count) {
        String topicKey = name(stream) + "/" + name(topic);
        RuntimeException failure = pollFailure.apply(topicKey);
        if (failure != null) {
            throw failure;
        }
        String key = topicKey + "/" + partition.orElseThrow();
        requireIncarnation(key, strategy.context());
        if (consumer.kind() == Consumer.Kind.ExternalGroup) {
            throw serverError(IggyErrorCode.FEATURE_UNAVAILABLE);
        }
        if (consumer.kind() == Consumer.Kind.ConsumerGroup) {
            requireOwned(clientId, topicKey, consumer, partition.get());
        }
        pollingClients
                .computeIfAbsent(key, ignored -> ConcurrentHashMap.newKeySet())
                .add(clientId);
        List<FakeMessage> payloads = partitions.getOrDefault(key, List.of());
        long requested = switch (strategy.kind()) {
            case Next ->
                consumer.kind() == Consumer.Kind.ConsumerGroup && groupOffsets.containsKey(key)
                        ? groupOffsets.get(key) + 1
                        : 0;
            case Offset -> strategy.value().longValueExact();
            case Last -> payloads.size() - count;
            default -> throw new AssertionError("Unexpected polling strategy: " + strategy.kind());
        };
        long start = Math.max(requested, firstRetained.getOrDefault(key, 0L));
        List<Message> messages = new ArrayList<>();
        long end = Math.min(payloads.size(), start + count);
        for (long offset = start; offset < end; offset++) {
            messages.add(message(offset, payloads.get((int) offset)));
        }
        return new PolledMessages(
                partition.get(),
                BigInteger.valueOf(payloads.size() - 1L),
                (long) messages.size(),
                messages,
                context(key));
    }

    private PartitionContext context(String key) {
        return new PartitionContext(
                BigInteger.valueOf(incarnations.getOrDefault(key, 1L)), BigInteger.ZERO, BigInteger.ZERO);
    }

    /** Refuses a context of another incarnation. One with incarnation 0 names none, and goes to the current one. */
    private void requireIncarnation(String key, Optional<PartitionContext> context) {
        if (context.isPresent()
                && context.get().incarnation().signum() != 0
                && context.get().incarnation().longValueExact() != incarnations.getOrDefault(key, 1L)) {
            throw serverError(IggyErrorCode.HISTORY_UNAVAILABLE);
        }
    }

    private void send(int clientId, StreamId stream, TopicId topic, Partitioning partitioning, List<Message> messages) {
        RuntimeException failure = sendFailure.apply(partitioning);
        if (failure != null) {
            throw failure;
        }
        sentPartitionings.add(partitioning);
        String streamName = name(stream);
        String topicName = name(topic);
        FakeStream fakeStream = streams.get(streamName);
        if (fakeStream == null || !fakeStream.topics().containsKey(topicName)) {
            throw serverError(IggyErrorCode.TOPIC_NAME_NOT_FOUND);
        }
        if (fakeStream.shadowOrigin() != null) {
            throw serverError(IggyErrorCode.SHADOW_STREAM_READ_ONLY);
        }
        int partition = partitioning.kind() == PartitioningKind.PartitionId
                ? ByteBuffer.wrap(partitioning.value())
                        .order(ByteOrder.LITTLE_ENDIAN)
                        .getInt()
                : 0;
        for (Message message : messages) {
            partitions
                    .computeIfAbsent(key(streamName, topicName, partition), ignored -> new CopyOnWriteArrayList<>())
                    .add(new FakeMessage(message.payload(), message.userHeaders()));
        }
        sendingClients.add(clientId);
        sends.add(streamName + "/" + topicName + " " + partitioning.kind() + "(" + partition + ") " + messages.size());
    }

    private Optional<ConsumerGroupAssignment> sync(int clientId, String topicKey, ConsumerId group) {
        List<Integer> joined = members.getOrDefault(topicKey + ":" + name(group), List.of());
        int member = joined.indexOf(clientId);
        if (member < 0) {
            return Optional.empty();
        }
        FakeStream stream = streams.get(topicKey.substring(0, topicKey.indexOf('/')));
        FakeTopic topic = stream.topics().get(topicKey.substring(topicKey.indexOf('/') + 1));
        List<Long> owned = new ArrayList<>();
        for (long partition = 0; partition < topic.partitionsCount(); partition++) {
            if (partition % joined.size() == member) {
                owned.add(partition);
            }
        }
        return Optional.of(new ConsumerGroupAssignment(1L, owned));
    }

    private void leave(int clientId, String topicKey, ConsumerId group) {
        List<Integer> joined = members.getOrDefault(topicKey + ":" + name(group), List.of());
        if (!joined.remove(Integer.valueOf(clientId))) {
            throw serverError(IggyErrorCode.CONSUMER_GROUP_MEMBER_NOT_FOUND);
        }
    }

    private void deleteOffset(int clientId, String topicKey, long partition, Consumer consumer) {
        if (consumer.kind() != Consumer.Kind.ConsumerGroup) {
            throw new AssertionError("The source deletes only the offsets that a group stored as itself");
        }
        requireOwned(clientId, topicKey, consumer, partition);
        String key = topicKey + "/" + partition;
        if (groupOffsets.remove(key) == null) {
            throw serverError(IggyErrorCode.RESOURCE_NOT_FOUND);
        }
        groupOffsetDeletes.add(key);
    }

    private void join(int clientId, String topicKey, ConsumerId group) {
        String groupKey = topicKey + ":" + name(group);
        if (!groups.contains(groupKey)) {
            throw serverError(IggyErrorCode.CONSUMER_GROUP_NAME_NOT_FOUND);
        }
        List<Integer> joined = members.computeIfAbsent(groupKey, ignored -> new CopyOnWriteArrayList<>());
        if (!joined.contains(clientId)) {
            joined.add(clientId);
        }
        joins.add(groupKey);
    }

    /** Refuses a partition that the server did not assign to the member, as {@code ConsumerGroupPartitionNotOwned}. */
    private void requireOwned(int clientId, String topicKey, Consumer group, long partition) {
        List<Integer> joined = members.getOrDefault(topicKey + ":" + name(group.id()), List.of());
        int member = joined.indexOf(clientId);
        if (member < 0 || partition % joined.size() != member) {
            throw serverError(IggyErrorCode.CONSUMER_GROUP_PARTITION_NOT_OWNED);
        }
    }

    @SuppressWarnings("checkstyle:ParameterNumber")
    private Object requestStore(
            int clientId,
            String topicKey,
            long partition,
            Consumer consumer,
            long offset,
            Optional<PartitionContext> context) {
        if (consumer.kind() == Consumer.Kind.ExternalGroup) {
            storeRequests.add(topicKey + "/" + partition + "=" + offset);
            try {
                requireStoreAllowed(topicKey + "/" + partition, partition, context);
            } catch (RuntimeException e) {
                storeFailures.add(
                        topicKey + "/" + partition + "=" + offset + ": " + ((IggyServerException) e).getErrorCode());
                throw e;
            }
        }
        if (!holdStores) {
            storeOffset(clientId, topicKey, partition, consumer, offset);
            return null;
        }
        CompletableFuture<Void> answer = new CompletableFuture<>();
        heldStores.add(() -> {
            try {
                storeOffset(clientId, topicKey, partition, consumer, offset);
                answer.complete(null);
            } catch (RuntimeException e) {
                answer.completeExceptionally(e);
            }
        });
        return answer;
    }

    private void requireStoreAllowed(String key, long partition, Optional<PartitionContext> context) {
        if (blockingOperation >= 0) {
            throw new IggyOperationException(IggyErrorCode.PARTITION_LANE_BLOCKED, blockingOperation, partition);
        }
        long uncertain = uncertainStore;
        if (uncertain >= 0) {
            uncertainStore = -1L;
            blockingOperation = uncertain;
            throw new IggyOperationException(IggyErrorCode.OPERATION_UNCERTAIN, uncertain);
        }
        requireIncarnation(key, context);
    }

    private void storeOffset(int clientId, String topicKey, long partition, Consumer consumer, long offset) {
        String key = topicKey + "/" + partition;
        switch (consumer.kind()) {
            case ConsumerGroup -> {
                requireOwned(clientId, topicKey, consumer, partition);
                groupOffsets.put(key, offset);
            }
            case ExternalGroup -> {
                if (!groups.contains(topicKey + ":" + name(consumer.id()))) {
                    throw serverError(IggyErrorCode.CONSUMER_GROUP_NAME_NOT_FOUND);
                }
                externalOffsets.put(key, offset);
                stores.add(key + "=" + offset);
            }
            default -> throw new AssertionError("The source stores no offset of a plain consumer");
        }
    }

    private Optional<ConsumerOffsetInfo> readOffset(String topicKey, long partition, Consumer consumer) {
        String key = topicKey + "/" + partition;
        Long stored = switch (consumer.kind()) {
            case ConsumerGroup -> groupOffsets.get(key);
            case ExternalGroup -> externalOffsets.get(key);
            case Consumer -> throw new AssertionError("The source reads no offset of a plain consumer");
        };
        if (stored == null) {
            return Optional.empty();
        }
        long current = partitions.getOrDefault(key, List.of()).size() - 1L;
        return Optional.of(new ConsumerOffsetInfo(partition, BigInteger.valueOf(current), BigInteger.valueOf(stored)));
    }

    private static StreamBase streamBase(String name, FakeStream stream) {
        Map<String, HeaderValue> derived = stream.shadowOrigin() == null
                ? Map.of()
                : Map.of(StreamOptionKey.SHADOW_ORIGIN.value(), HeaderValue.fromString(stream.shadowOrigin()));
        return new StreamBase(1L, BigInteger.ZERO, name, "0", BigInteger.ZERO, 1L, Map.of(), derived);
    }

    private static Message message(long offset, FakeMessage stored) {
        MessageHeader header = Message.of("").header();
        return new Message(
                new MessageHeader(
                        header.checksum(),
                        header.id(),
                        BigInteger.valueOf(offset),
                        BigInteger.valueOf(FIRST_TIMESTAMP_MICROS + offset * 1000),
                        header.originTimestamp(),
                        header.userHeadersLength(),
                        (long) stored.payload().length,
                        header.reserved()),
                stored.payload(),
                stored.headers());
    }

    private static String key(String stream, String topic, int partition) {
        return stream + "/" + topic + "/" + partition;
    }

    /** Streams and topics have names only, so a numeric ID names none of them, even one whose name is that number. */
    private static String name(StreamId stream) {
        return stream.getName() != null ? stream.getName() : "#" + stream.getId();
    }

    private static String name(TopicId topic) {
        return topic.getName() != null ? topic.getName() : "#" + topic.getId();
    }

    private static String name(ConsumerId consumer) {
        return consumer.getName() != null ? consumer.getName() : String.valueOf(consumer.getId());
    }

    /** A client of {@code type} whose methods answer with {@code handlers} by name, failing for an error thrown. */
    @SuppressWarnings("unchecked")
    private static <C> C proxy(Class<C> type, Map<String, Function<Object[], Object>> handlers) {
        return (C) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, called, arguments) -> {
            Function<Object[], Object> handler = handlers.get(called.getName());
            if (handler == null) {
                throw new AssertionError("Unexpected call: " + called);
            }
            try {
                Object result = handler.apply(arguments);
                return result instanceof CompletableFuture<?> pending
                        ? pending
                        : CompletableFuture.completedFuture(result);
            } catch (RuntimeException e) {
                return CompletableFuture.failedFuture(e);
            }
        });
    }

    /** A client of {@code type} whose methods answer with {@code handlers} by name, at once. */
    @SuppressWarnings("unchecked")
    private static <C> C blockingProxy(Class<C> type, Map<String, Function<Object[], Object>> handlers) {
        return (C) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, called, arguments) -> {
            Function<Object[], Object> handler = handlers.get(called.getName());
            if (handler == null) {
                throw new AssertionError("Unexpected call: " + called);
            }
            return handler.apply(arguments);
        });
    }

    private record FakeMessage(byte[] payload, Map<HeaderKey, HeaderValue> headers) {}

    private record FakeStream(String shadowOrigin, Map<String, FakeTopic> topics) {}

    private record FakeTopic(TopicType type, int partitionsCount) {}

    @SuppressWarnings("unchecked")
    private final class Client extends AsyncIggyTcpClient {

        private final int clientId = nextClientId.incrementAndGet();

        private Client() {
            super("localhost", 8090);
        }

        @Override
        public MessagesClient messages() {
            return proxy(MessagesClient.class, Map.of("pollMessages", arguments -> {
                if ((Boolean) arguments[6]) {
                    throw new AssertionError("The source must not commit on poll");
                }
                return poll(
                        clientId,
                        (StreamId) arguments[0],
                        (TopicId) arguments[1],
                        (Optional<Long>) arguments[2],
                        (Consumer) arguments[3],
                        (PollingStrategy) arguments[4],
                        (Long) arguments[5]);
            }));
        }

        @Override
        public ConsumerGroupsClient consumerGroups() {
            return proxy(
                    ConsumerGroupsClient.class,
                    Map.of(
                            "joinConsumerGroup",
                            arguments -> {
                                join(clientId, topicKey(arguments), (ConsumerId) arguments[2]);
                                return null;
                            },
                            "syncConsumerGroup",
                            arguments -> sync(clientId, topicKey(arguments), (ConsumerId) arguments[2]),
                            "leaveConsumerGroup",
                            arguments -> {
                                leave(clientId, topicKey(arguments), (ConsumerId) arguments[2]);
                                return null;
                            },
                            "getConsumerGroup",
                            arguments -> {
                                String group = name((ConsumerId) arguments[2]);
                                return groups.contains(name((StreamId) arguments[0]) + "/"
                                                + name((TopicId) arguments[1]) + ":" + group)
                                        ? Optional.of(new ConsumerGroupDetails(1L, group, 1L, 0L, List.of()))
                                        : Optional.empty();
                            }));
        }

        @Override
        public ConsumerOffsetsClient consumerOffsets() {
            return proxy(
                    ConsumerOffsetsClient.class,
                    Map.of(
                            "storeConsumerOffset",
                            arguments -> requestStore(
                                    clientId,
                                    topicKey(arguments),
                                    arguments[2] instanceof Optional<?> partition
                                            ? (Long) partition.orElseThrow()
                                            : (Long) arguments[2],
                                    (Consumer) arguments[3],
                                    ((BigInteger) arguments[4]).longValueExact(),
                                    arguments.length > 5
                                            ? Optional.of((PartitionContext) arguments[5])
                                            : Optional.empty()),
                            "deleteConsumerOffset",
                            arguments -> {
                                deleteOffset(
                                        clientId,
                                        topicKey(arguments),
                                        ((Optional<Long>) arguments[2]).orElseThrow(),
                                        (Consumer) arguments[3]);
                                return null;
                            },
                            "getConsumerOffset",
                            arguments -> readOffset(
                                    topicKey(arguments), ((Optional<Long>) arguments[2]).orElseThrow(), (Consumer)
                                            arguments[3])));
        }

        @Override
        public SystemClient system() {
            return proxy(
                    SystemClient.class,
                    Map.of("getClusterMetadata", arguments -> new ClusterMetadata(clusterName, List.of())));
        }

        @Override
        public StreamsClient streams() {
            return proxy(
                    StreamsClient.class,
                    Map.of(
                            "getStream", arguments -> stream(name((StreamId) arguments[0])),
                            "getStreamsPage", arguments -> streamsPage((NamedPageQuery) arguments[0])));
        }

        @Override
        public TopicsClient topics() {
            return proxy(
                    TopicsClient.class,
                    Map.of(
                            "getTopic",
                            arguments -> topic(name((StreamId) arguments[0]), name((TopicId) arguments[1]))));
        }

        private static String topicKey(Object[] arguments) {
            return name((StreamId) arguments[0]) + "/" + name((TopicId) arguments[1]);
        }

        @Override
        public CompletableFuture<Void> abandonOperation(long operationId) {
            abandoned.add(operationId);
            if (blockingOperation != operationId) {
                return CompletableFuture.failedFuture(
                        new IggyOperationException(IggyErrorCode.OPERATION_NOT_RETAINED, operationId));
            }
            blockingOperation = -1L;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> close() {
            return CompletableFuture.completedFuture(null);
        }
    }

    @SuppressWarnings("unchecked")
    private final class BlockingClient extends IggyTcpClient {

        private final int clientId = nextClientId.incrementAndGet();

        private BlockingClient() {
            super("localhost", 8090);
        }

        @Override
        public org.apache.iggy.client.blocking.StreamsClient streams() {
            return blockingProxy(
                    org.apache.iggy.client.blocking.StreamsClient.class,
                    Map.of("getStream", arguments -> stream(name((StreamId) arguments[0]))));
        }

        @Override
        public org.apache.iggy.client.blocking.MessagesClient messages() {
            return blockingProxy(
                    org.apache.iggy.client.blocking.MessagesClient.class, Map.of("sendMessages", arguments -> {
                        send(
                                clientId,
                                (StreamId) arguments[0],
                                (TopicId) arguments[1],
                                (Partitioning) arguments[2],
                                (List<Message>) arguments[3]);
                        return null;
                    }));
        }

        @Override
        public void close() {}
    }
}
