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

import org.apache.flink.api.connector.source.ReaderInfo;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.apache.iggy.client.async.reader.GeoSources;
import org.apache.iggy.client.async.reader.GeoTopicFinder;
import org.apache.iggy.client.async.reader.GeoTopicFinder.GeoTopicLog;
import org.apache.iggy.client.async.reader.GeoTopicFinder.GeoTopics;
import org.apache.iggy.client.async.reader.IggyGeoConsumerBuilder;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.partition.Partition;
import org.apache.iggy.topic.TopicDetails;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Split enumerator for Iggy source.
 * Discovers partitions and assigns them to source readers.
 *
 * <p>A discovered split starts at the consumer group's offset. Its reader checkpoints the offset it reached, so the
 * enumerator only remembers which splits it created.
 *
 * <p>The readers store the offsets of the group's external offsets, which the server accepts only once the consumer
 * group exists on the topic. So a topic is read once the group exists on it, and until then the enumerator looks for
 * the group again every discovery interval.
 *
 * <p>With shadow topics it finds the topic and its shadows as {@link GeoTopicFinder} does, and searches again every
 * discovery interval. It adds the splits of a new shadow or of new partitions, and retires the splits of a shadow that
 * is gone: it stops assigning them and tells the readers to drop them.
 *
 * <p>A restored reader keeps none of its splits but reports them as it registers, and the enumerator assigns each to
 * its owner, unless it retired the split or assigned it again since the checkpoint. So no split is read by its former
 * reader and its owner at once after a rescale.
 */
public class IggySourceSplitEnumerator implements SplitEnumerator<IggySourceSplit, IggySourceEnumeratorState> {

    private static final Logger log = LoggerFactory.getLogger(IggySourceSplitEnumerator.class);

    private final SplitEnumeratorContext<IggySourceSplit> context;
    private final AsyncIggyTcpClient asyncClient;
    private final String streamId;
    private final String topicId;
    private final String consumerGroupName;

    @Nullable private final GeoSources geoSources;

    private final Duration discoveryInterval;

    private final Map<String, IggySourceSplit> pendingSplits = new LinkedHashMap<>();
    private final Map<String, IggySourceSplit> assignedSplits = new LinkedHashMap<>();
    // The reader each split went to since the enumerator started. A split of a restored state has none until a reader
    // reports it.
    private final Map<String, Integer> assignedTo = new HashMap<>();
    // The splits of the restored state that no reader has reported yet.
    private final Set<String> unreportedSplitIds = new LinkedHashSet<>();
    private final Set<String> retiredSplitIds = new LinkedHashSet<>();
    // The streams whose problem has been logged, with that problem, so each is logged once.
    private final Map<String, String> reportedStreams = new HashMap<>();
    // Tracked by the discovery and cleaned by a call of its own, so the cleanup does not hold back the discovered
    // splits.
    private final LegacyGroupOffsets legacyGroupOffsets;
    // Read by the discovery, which runs on another thread: the streams it need not check for the group.
    private volatile Set<String> readStreams = Set.of();
    // Written and read by the discovery of a topic without shadows only, whose calls run one after another.
    private volatile boolean topicListed;
    private boolean discovered;
    private boolean discoveryFailing;
    private boolean cleaningLegacyOffsets;

    /**
     * Creates a split enumerator for the partitions of one topic.
     *
     * @param context           the split enumerator context
     * @param asyncClient       the async Iggy client
     * @param streamId          the stream ID
     * @param topicId           the topic ID
     * @param consumerGroupName the consumer group, which must exist on the topic before it is read
     * @param initialState      the initial state (for recovery)
     */
    public IggySourceSplitEnumerator(
            SplitEnumeratorContext<IggySourceSplit> context,
            AsyncIggyTcpClient asyncClient,
            String streamId,
            String topicId,
            String consumerGroupName,
            @Nullable IggySourceEnumeratorState initialState) {
        this(
                context,
                asyncClient,
                streamId,
                topicId,
                consumerGroupName,
                null,
                IggyGeoConsumerBuilder.DEFAULT_DISCOVERY_INTERVAL,
                initialState);
    }

    /**
     * Creates a split enumerator for a geo topic and its shadow topics.
     *
     * @param context           the split enumerator context
     * @param asyncClient       the async Iggy client
     * @param streamId          the stream ID
     * @param topicId           the topic ID
     * @param consumerGroupName the consumer group, which must exist on a topic before it is read
     * @param geoSources        the topics to read, or null for the partitions of the topic alone
     * @param discoveryInterval how often to look for shadow topics that appeared or went away, and for the group on a
     *                          topic that is not read yet
     * @param initialState      the initial state (for recovery)
     */
    @SuppressWarnings("checkstyle:ParameterNumber")
    public IggySourceSplitEnumerator(
            SplitEnumeratorContext<IggySourceSplit> context,
            AsyncIggyTcpClient asyncClient,
            String streamId,
            String topicId,
            String consumerGroupName,
            @Nullable GeoSources geoSources,
            Duration discoveryInterval,
            @Nullable IggySourceEnumeratorState initialState) {

        this.context = context;
        this.asyncClient = asyncClient;
        this.streamId = streamId;
        this.topicId = topicId;
        this.consumerGroupName = consumerGroupName;
        this.geoSources = geoSources;
        this.discoveryInterval = discoveryInterval;
        this.legacyGroupOffsets = new LegacyGroupOffsets(asyncClient, ConsumerId.of(consumerGroupName));

        if (initialState != null) {
            initialState.getPendingSplits().forEach(split -> pendingSplits.put(split.splitId(), split));
            initialState.getAssignedSplits().forEach(split -> assignedSplits.put(split.splitId(), split));
            unreportedSplitIds.addAll(assignedSplits.keySet());
            retiredSplitIds.addAll(initialState.getRetiredSplitIds());
        }
    }

    @Override
    public void start() {
        readStreams = streamsOf(allSplits());
        long periodMillis = discoveryInterval.toMillis();
        if (geoSources == null) {
            context.callAsync(this::discoverTopic, this::applyDiscovery, 0L, periodMillis);
        } else {
            context.callAsync(this::discoverGeoTopic, this::applyDiscovery, 0L, periodMillis);
        }
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        // Splits are pushed to their owners as they register.
    }

    @Override
    public void addSplitsBack(List<IggySourceSplit> splits, int subtaskId) {
        // These splits reached the reader after its last checkpoint, so they come back with the offsets they were
        // assigned with and go to their owner when it registers again.
        for (IggySourceSplit split : splits) {
            assignedSplits.remove(split.splitId());
            assignedTo.remove(split.splitId());
            if (!retiredSplitIds.contains(split.splitId())) {
                pendingSplits.put(split.splitId(), split);
            }
        }
        assignSplits();
    }

    @Override
    public void addReader(int subtaskId) {
        Map<Integer, ReaderInfo> readers = context.registeredReaders();
        ReaderInfo reader = readers.get(subtaskId);
        List<IggySourceSplit> reported = reader == null ? null : reader.getReportedSplitsOnRegistration();
        if (reported != null) {
            reported.forEach(split -> takeReported(split, subtaskId));
        }
        // Every reader reported its splits, so nobody reads the rest.
        if (!unreportedSplitIds.isEmpty() && readers.size() >= context.currentParallelism()) {
            for (String splitId : unreportedSplitIds) {
                IggySourceSplit split = assignedSplits.remove(splitId);
                if (split != null) {
                    pendingSplits.put(splitId, split);
                }
            }
            unreportedSplitIds.clear();
        }
        // A reader of a version without split reassignment keeps its splits, and may hold one retired since.
        if (!retiredSplitIds.isEmpty()) {
            context.sendEventToSourceReader(subtaskId, new IggySplitsRetiredEvent(retiredSplitIds));
        }
        assignSplits();
    }

    /**
     * Takes back a split that a reader held at its checkpoint, unless the split was retired, or assigned again since:
     * a split assigned after the checkpoint came back as pending or is read by another reader.
     */
    private void takeReported(IggySourceSplit split, int subtaskId) {
        String splitId = split.splitId();
        if (retiredSplitIds.contains(splitId) || pendingSplits.containsKey(splitId)) {
            return;
        }
        Integer holder = assignedTo.get(splitId);
        if (holder != null && holder != subtaskId) {
            return;
        }
        unreportedSplitIds.remove(splitId);
        assignedSplits.remove(splitId);
        assignedTo.remove(splitId);
        pendingSplits.put(splitId, split);
    }

    @Override
    public IggySourceEnumeratorState snapshotState(long checkpointId) {
        return new IggySourceEnumeratorState(pendingSplits.values(), assignedSplits.values(), retiredSplitIds);
    }

    @Override
    public void close() throws IOException {
        try {
            asyncClient.close().join();
        } catch (RuntimeException e) {
            throw new IOException("Failed to close the Iggy client of the split enumerator", e);
        }
    }

    /**
     * Runs on a worker thread of the context, and reads no state of the enumerator but the volatile read streams. It
     * finds the partitions once, after the group exists, and finds nothing at each later call.
     */
    private Discovery discoverTopic() {
        if (topicListed) {
            return new Discovery(List.of(), Set.of(), Map.of());
        }
        if (!readStreams.contains(streamId)) {
            Optional<String> problem =
                    groupProblem(IggyIdentifiers.streamId(streamId), IggyIdentifiers.topicId(topicId), topicId);
            if (problem.isPresent()) {
                return new Discovery(List.of(), Set.of(streamId), Map.of(streamId, problem.get()));
            }
        }
        Optional<TopicDetails> topicDetails = asyncClient
                .topics()
                .getTopic(IggyIdentifiers.streamId(streamId), IggyIdentifiers.topicId(topicId))
                .join();
        topicListed = topicDetails.isPresent();
        List<IggySourceSplit> splits = new ArrayList<>();
        topicDetails.ifPresent(details -> addSplits(splits, streamId, topicId, details, null));
        trackLegacyOffsets(splits);
        return new Discovery(splits, Set.of(), Map.of());
    }

    /** Runs on a worker thread of the context, and reads no state of the enumerator but the volatile read streams. */
    private Discovery discoverGeoTopic() {
        GeoTopics found = new GeoTopicFinder(asyncClient.streams(), asyncClient.topics())
                .find(IggyIdentifiers.streamId(streamId), IggyIdentifiers.topicId(topicId), geoSources)
                .join();
        Set<String> known = readStreams;
        List<IggySourceSplit> splits = new ArrayList<>();
        Set<String> waiting = new HashSet<>();
        Map<String, String> problems = new HashMap<>();
        for (GeoTopicLog topicLog : found.logs()) {
            Optional<String> origin = topicLog.origin().name();
            String stream = origin.isEmpty() ? streamId : topicLog.stream();
            String topic = origin.isEmpty() ? topicId : topicLog.topic().name();
            if (!known.contains(stream)) {
                Optional<String> problem = origin.isEmpty()
                        ? groupProblem(IggyIdentifiers.streamId(stream), IggyIdentifiers.topicId(topic), topic)
                        : groupProblem(StreamId.of(stream), TopicId.of(topic), topic);
                if (problem.isPresent()) {
                    waiting.add(stream);
                    problems.put(stream, problem.get());
                    continue;
                }
            }
            addSplits(splits, stream, topic, topicLog.topic(), origin.orElse(null));
        }
        found.unreadable().forEach((shadowStream, error) -> {
            waiting.add(shadowStream);
            problems.put(shadowStream, "its topic cannot be looked up: " + error.getMessage());
        });
        trackLegacyOffsets(splits);
        return new Discovery(splits, waiting, problems);
    }

    /** An earlier version of the source read no shadow topics, so only the topic in this cluster can hold such offsets. */
    private void trackLegacyOffsets(List<IggySourceSplit> splits) {
        List<Integer> localPartitions = new ArrayList<>(splits.size());
        for (IggySourceSplit split : splits) {
            if (split.getOrigin().isEmpty()) {
                localPartitions.add(split.getPartitionId());
            }
        }
        if (!localPartitions.isEmpty()) {
            legacyGroupOffsets.track(streamId, topicId, localPartitions);
        }
    }

    private Optional<String> groupProblem(StreamId stream, TopicId topic, String topicName) {
        try {
            boolean exists = asyncClient
                    .consumerGroups()
                    .getConsumerGroup(stream, topic, ConsumerId.of(consumerGroupName))
                    .join()
                    .isPresent();
            return exists
                    ? Optional.empty()
                    : Optional.of("it has no consumer group " + consumerGroupName + " on topic " + topicName
                            + ". Create it to read the topic");
        } catch (CompletionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            return Optional.of("its consumer group cannot be looked up: " + cause.getMessage());
        }
    }

    private void applyDiscovery(Discovery discovery, Throwable error) {
        if (error != null) {
            handleDiscoveryFailure(error);
            return;
        }
        discovered = true;
        discoveryFailing = false;
        reportProblems(discovery.problems());

        Set<String> discoveredIds = new HashSet<>();
        for (IggySourceSplit split : discovery.splits()) {
            String splitId = split.splitId();
            discoveredIds.add(splitId);
            if (pendingSplits.containsKey(splitId) || assignedSplits.containsKey(splitId)) {
                continue;
            }
            if (retiredSplitIds.remove(splitId)) {
                log.info("Split {} is back, reading it again from the consumer group's offset", splitId);
            }
            pendingSplits.put(splitId, split);
        }
        if (geoSources != null) {
            retireMissing(discoveredIds, discovery.waitingStreams());
        }
        readStreams = streamsOf(allSplits());
        assignSplits();
        cleanLegacyOffsets();
    }

    /** Deletes the offsets that the group stored as itself after the discovered splits went out, one cleanup at a time. */
    private void cleanLegacyOffsets() {
        if (cleaningLegacyOffsets) {
            return;
        }
        cleaningLegacyOffsets = true;
        context.callAsync(
                () -> {
                    legacyGroupOffsets.clean();
                    return null;
                },
                (ignored, error) -> {
                    cleaningLegacyOffsets = false;
                    if (error != null) {
                        log.warn(
                                "Failed to delete the offsets that consumer group {} stored as itself",
                                consumerGroupName,
                                error);
                    }
                });
    }

    private void handleDiscoveryFailure(Throwable error) {
        Throwable cause = error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
        if (!discovered || cause instanceof IggyValidationException) {
            throw new IllegalStateException("Failed to discover the partitions of " + streamId + "/" + topicId, cause);
        }
        if (!discoveryFailing) {
            log.warn(
                    "Failed to discover the topics of {}/{}, trying again in {}: {}",
                    streamId,
                    topicId,
                    discoveryInterval,
                    cause.getMessage());
        }
        discoveryFailing = true;
    }

    private void reportProblems(Map<String, String> problems) {
        problems.forEach((stream, problem) -> {
            if (!problem.equals(reportedStreams.put(stream, problem))) {
                log.warn("Stream {} is not read yet: {}", stream, problem);
            }
        });
        reportedStreams.keySet().retainAll(problems.keySet());
    }

    /** Retires each split that the discovery did not find, unless its stream exists but cannot be read yet. */
    private void retireMissing(Set<String> discoveredIds, Set<String> waitingStreams) {
        Set<String> retired = new LinkedHashSet<>();
        for (IggySourceSplit split : allSplits()) {
            String splitId = split.splitId();
            if (!discoveredIds.contains(splitId) && !waitingStreams.contains(split.getStreamId())) {
                retired.add(splitId);
            }
        }
        if (retired.isEmpty()) {
            return;
        }
        pendingSplits.keySet().removeAll(retired);
        assignedSplits.keySet().removeAll(retired);
        assignedTo.keySet().removeAll(retired);
        unreportedSplitIds.removeAll(retired);
        retiredSplitIds.addAll(retired);
        log.info("Stops reading the splits {}, whose shadow topic or partition is gone", retired);
        IggySplitsRetiredEvent event = new IggySplitsRetiredEvent(retired);
        for (int reader : context.registeredReaders().keySet()) {
            context.sendEventToSourceReader(reader, event);
        }
    }

    /** Assigns each pending split to its owner, or keeps it pending until its owner registers. */
    private void assignSplits() {
        Set<Integer> readers = context.registeredReaders().keySet();
        if (readers.isEmpty() || pendingSplits.isEmpty()) {
            return;
        }
        int parallelism = context.currentParallelism();
        Map<Integer, List<IggySourceSplit>> assignments = new HashMap<>();
        Iterator<IggySourceSplit> pending = pendingSplits.values().iterator();
        while (pending.hasNext()) {
            IggySourceSplit split = pending.next();
            int owner = owner(split, parallelism);
            if (readers.contains(owner)) {
                assignments.computeIfAbsent(owner, ignored -> new ArrayList<>()).add(split);
                assignedSplits.put(split.splitId(), split);
                assignedTo.put(split.splitId(), owner);
                pending.remove();
            }
        }
        if (!assignments.isEmpty()) {
            context.assignSplits(new SplitsAssignment<>(assignments));
        }
    }

    /**
     * The reader that reads a split: the partitions of each topic go to the readers in turn, from a reader that
     * depends on the topic. A split waits for its owner rather than going to the readers registered so far, which at
     * the start of a job is often only the first one.
     */
    static int owner(IggySourceSplit split, int parallelism) {
        int first = Math.floorMod((split.getStreamId() + "/" + split.getTopicId()).hashCode(), parallelism);
        return Math.floorMod(first + split.getPartitionId(), parallelism);
    }

    private List<IggySourceSplit> allSplits() {
        return Stream.concat(pendingSplits.values().stream(), assignedSplits.values().stream())
                .toList();
    }

    private static Set<String> streamsOf(Collection<IggySourceSplit> splits) {
        return splits.stream().map(IggySourceSplit::getStreamId).collect(Collectors.toUnmodifiableSet());
    }

    private static void addSplits(
            List<IggySourceSplit> splits, String stream, String topic, TopicDetails details, @Nullable String origin) {
        if (details.partitions() == null) {
            return;
        }
        for (Partition partition : details.partitions()) {
            IggySourceSplit split = IggySourceSplit.fromGroupOffset(
                    stream, topic, partition.id().intValue());
            splits.add(origin == null ? split : split.withOrigin(origin));
        }
    }

    /**
     * What one discovery found.
     *
     * @param splits the splits of every topic found, each starting at the consumer group's offset
     * @param waitingStreams the streams that exist but cannot be read yet, whose splits stay
     * @param problems why each of those streams cannot be read yet
     */
    private record Discovery(List<IggySourceSplit> splits, Set<String> waitingStreams, Map<String, String> problems) {}
}
