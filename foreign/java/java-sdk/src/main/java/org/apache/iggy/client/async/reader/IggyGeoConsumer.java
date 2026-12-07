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

import org.apache.iggy.client.async.reader.LogCatalog.ShadowStream;
import org.apache.iggy.client.async.reader.LogCatalog.TopicNames;
import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.PollingStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.iggy.client.async.reader.ReaderSupport.unwrap;

/**
 * Reads a geo topic and its shadow topics as one stream of messages, through one consumer group name.
 *
 * <p>A geo topic exists in each datacenter under the same stream and topic name. In this cluster, the messages written
 * in another datacenter are in a read-only shadow topic of the same name, in the shadow stream of that datacenter. This
 * consumer reads the topic in this cluster and each shadow of it through an {@link IggyConsumer} of the same group
 * name, which joins a group of that name on each topic. Build one with {@link PartitionReaderBuilder#withShadows()}.
 *
 * <ul>
 *   <li>Each topic is a separate log, with its own group, offsets and partition assignment. Each log commits as the
 *       commit policy of the reader options says, and {@link #commit} stores a checkpoint in the log that yielded it.
 *   <li>Each message names its log in {@link GeoReceivedMessage#origin()}. Order holds within one origin and partition
 *       only. Shadow topics serve their messages seconds after the topic in their own datacenter does.
 *   <li>The consumer takes turns between the logs that have messages, so no log holds back the others. Each shadow
 *       topic is read from the moment its consumer joins its group, and the build waits for no join of a shadow.
 *   <li>Every discovery interval it lists the streams: it starts reading each new shadow topic, and stops reading each
 *       one that is gone, such as the shadow of a retired origin. The list holds only the streams that the user may
 *       read.
 *   <li>An error of one log fails {@link #next()} with a {@link GeoReadException} that names its origin, and the other
 *       logs read on. A shadow topic that the consumer cannot open is reported once and tried again later, and so is
 *       a failed shutdown of the consumer of a shadow topic that is gone.
 * </ul>
 *
 * <p>A message counts in its log only once {@link #next()} yields it, so the messages that a log read and the consumer
 * did not yield yet stay uncounted, also at {@link #shutdown()}. Once a result is on its way to the future of
 * {@link #next()}, a cancel or a timeout of that future returns false, and the future completes with the result.
 *
 * <p>The futures of {@link #next()} and of the build complete on the thread of the consumer, which applies the results
 * of every log, or on the thread that calls {@link #next()}. A callback that blocks stalls every log, so it must not
 * block: run blocking work with an async variant such as {@code thenApplyAsync} on an executor of the application.
 *
 * <p>One caller at a time calls {@link #next()}. Call {@link #shutdown()} when done.
 */
public final class IggyGeoConsumer {
    /** A shadow stream is named {@code __shadow_{origin}_{stream}}, the only link from it to the stream it shadows. */
    static final String SHADOW_STREAM_PREFIX = "__shadow_";

    /** A shadow that keeps refusing is tried again after at most {@code 2^4} discovery intervals. */
    static final int MAX_REFUSAL_BACKOFF_STEPS = 4;

    private static final Logger log = LoggerFactory.getLogger(IggyGeoConsumer.class);
    private static final AtomicLong CONSUMERS = new AtomicLong();
    private static final Set<IggyErrorCode> MISSING_LOG_CODES = EnumSet.of(
            IggyErrorCode.STREAM_ID_NOT_FOUND,
            IggyErrorCode.STREAM_NAME_NOT_FOUND,
            IggyErrorCode.TOPIC_ID_NOT_FOUND,
            IggyErrorCode.TOPIC_NAME_NOT_FOUND);

    private final String name;
    private final StreamId stream;
    private final TopicId topic;
    private final GeoSources sources;
    private final long discoveryNanos;
    private final LogCatalog catalog;
    // Runs the searches and applies every result that arrives later, so the state changes on one thread besides the
    // calls of the application, and no callback runs under the lock of another consumer.
    private final ScheduledThreadPoolExecutor timer;

    // Everything below is guarded by this.
    private Phase phase = Phase.STARTING;
    private TopicNames names;
    // The shadow streams of the stream of the consumer in the latest listing.
    private Set<String> listed = Set.of();
    private final List<TopicLog> logs = new ArrayList<>();
    // The index in logs of the log that gets the next turn. A log that yields passes the turn to the one after it.
    private int turn;
    // Errors of the logs that arrived while nobody waited. Their messages stay in their consumers until yielded.
    private final Deque<Failed> failures = new ArrayDeque<>();
    private final Deque<GeoReadException> errors = new ArrayDeque<>();
    private Pending waiting;
    private TopicLog lastYielded;
    private long nextKey;
    // The joins of shadow topics in flight, by shadow stream.
    private final Map<String, CompletableFuture<Joined>> joins = new HashMap<>();
    private final Map<String, Refused> refused = new HashMap<>();
    // The shutdowns of the consumers of shadows that are gone, by shadow stream. None is joined again before its old
    // consumer has left its group.
    private final Map<String, CompletableFuture<Closed>> removing = new HashMap<>();
    private boolean listingFailed;
    private ScheduledFuture<?> nextSearch;
    private CompletableFuture<Void> closed;

    IggyGeoConsumer(
            String name, StreamId stream, TopicId topic, GeoSources sources, Duration discovery, LogCatalog catalog) {
        this.name = name;
        this.stream = stream;
        this.topic = topic;
        this.sources = sources;
        this.discoveryNanos = discovery.toNanos();
        this.catalog = catalog;
        this.timer = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable, "iggy-geo-consumer-" + CONSUMERS.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        });
        this.timer.setRemoveOnCancelPolicy(true);
    }

    /** The name of the consumer group on each topic. */
    public String name() {
        return name;
    }

    /** The stream of the topic in this cluster. */
    public StreamId stream() {
        return stream;
    }

    /** The topic in this cluster. */
    public TopicId topic() {
        return topic;
    }

    /** The origins of the logs that the consumer reads now, the topic in this cluster first when it reads it. */
    public synchronized List<GeoOrigin> origins() {
        return logs.stream()
                .map(source -> source.origin)
                .sorted((left, right) -> Boolean.compare(left.isShadow(), right.isShadow()))
                .toList();
    }

    /**
     * The next message of any log. Fails with a {@link GeoReadException} for an error of one log or of the search for
     * shadow topics, after which the consumer goes on. Errors of the search come first.
     */
    public CompletableFuture<GeoReceivedMessage> next() {
        synchronized (this) {
            if (phase != Phase.READY) {
                return CompletableFuture.failedFuture(new IggyClientException("The consumer is shut down"));
            }
            countLastYielded();
            Pending result = new Pending();
            waiting = result;
            // The caller holds no callback on the future yet, so completing it here runs nothing under the lock.
            deliver().run();
            return result;
        }
    }

    /**
     * Stores the offset of a checkpoint that this consumer yielded, in the log that yielded it, as
     * {@link IggyConsumer#commit} does.
     *
     * @return a future that fails with {@link IggyErrorCode#INVALID_COMMAND} for a checkpoint that no log of this
     *         consumer yielded, also one of a shadow topic that is gone, or with the errors of {@link IggyConsumer#commit}
     */
    public CompletableFuture<Void> commit(GeoCheckpoint checkpoint) {
        return consumerOf(checkpoint)
                .map(consumer -> consumer.commit(checkpoint.checkpoint()))
                .orElseGet(() -> CompletableFuture.failedFuture(notYielded()));
    }

    /**
     * Counts a checkpoint that this consumer yielded, in the log that yielded it, as {@link IggyConsumer#mark} does.
     *
     * @return a future that fails with {@link IggyErrorCode#INVALID_COMMAND} for a checkpoint that no log of this
     *         consumer yielded, or with the errors of {@link IggyConsumer#mark}
     */
    public CompletableFuture<Void> mark(GeoCheckpoint checkpoint) {
        return consumerOf(checkpoint)
                .map(consumer -> consumer.mark(checkpoint.checkpoint()))
                .orElseGet(() -> CompletableFuture.failedFuture(notYielded()));
    }

    /**
     * Sets the next read position of {@code partitionId} in the log of {@code origin}, as {@link IggyConsumer#seek}
     * does. Take {@code origin} from the {@link GeoReadException} that stopped the partition.
     *
     * @return a future that fails with {@link IggyErrorCode#INVALID_CONFIGURATION} after {@link #shutdown()}, with
     *         {@link IggyErrorCode#INVALID_COMMAND} when the consumer reads no log of {@code origin}, or with the errors
     *         of {@link IggyConsumer#seek}
     */
    public CompletableFuture<Void> seek(GeoOrigin origin, long partitionId, PollingStrategy start) {
        // The messages of the partition that the log read and this consumer did not yield wait in the log, whose seek
        // drops them once it moves and hands them back when it fails.
        LogConsumer consumer;
        synchronized (this) {
            if (phase != Phase.READY) {
                return CompletableFuture.failedFuture(
                        refusal(IggyErrorCode.INVALID_CONFIGURATION, "The consumer is shut down"));
            }
            TopicLog source = logs.stream()
                    .filter(candidate -> candidate.origin.equals(origin))
                    .findFirst()
                    .orElse(null);
            if (source == null) {
                return CompletableFuture.failedFuture(
                        refusal(IggyErrorCode.INVALID_COMMAND, "The consumer reads no log of origin " + origin));
            }
            consumer = source.consumer;
        }
        return consumer.seek(partitionId, start);
    }

    /**
     * Shuts down the consumer of each log, as {@link IggyConsumer#shutdown()} does: each one stores what its commit
     * policy says and leaves its group. The consumers of shadow topics that are still joining or still shutting down
     * finish too. A cancel of the returned future does not stop the shutdown, and every call returns its result.
     *
     * @return a future that fails with the first error of a shutdown, that of the topic in this cluster first. Every log
     *         shuts down whatever the others return.
     */
    public CompletableFuture<Void> shutdown() {
        Handover abandoned = Handover.NONE;
        List<CompletableFuture<Closed>> closing;
        CompletableFuture<Void> result;
        synchronized (this) {
            if (closed != null) {
                return closed.copy();
            }
            log.info("Shutting down geo consumer: {}...", name);
            phase = Phase.CLOSING;
            closed = new CompletableFuture<>();
            result = closed;
            if (waiting != null) {
                abandoned = handOver(null, new IggyClientException("The consumer is shut down"));
            }
            closing = takeForShutdown();
        }
        abandoned.run();
        CompletableFuture.allOf(closing.toArray(CompletableFuture[]::new))
                .whenComplete((ignored, error) -> finishShutdown(closing, result));
        return result.copy();
    }

    /**
     * Checks the topic in this cluster when it reads it and opens its consumer, lists the streams and starts a consumer
     * for each shadow topic. It waits for the listing, not for the joins of the shadow topics.
     */
    CompletableFuture<IggyGeoConsumer> start() {
        log.info(
                "Initializing geo consumer: {} for stream: {}, topic: {}, sources: {}...",
                name,
                stream,
                topic,
                sources);
        CompletableFuture<IggyGeoConsumer> started = new CompletableFuture<>();
        attempt(this::openLocal).thenCompose(this::adopt).whenComplete((ignored, error) -> {
            if (error != null) {
                synchronized (this) {
                    phase = Phase.CLOSED;
                }
                timer.shutdownNow();
                started.completeExceptionally(unwrap(error));
                return;
            }
            synchronized (this) {
                phase = Phase.READY;
                log.info(
                        "Geo consumer: {} has been initialized. It reads {} topics, and {} more are joining.",
                        name,
                        logs.size(),
                        joins.size());
            }
            if (!started.complete(this)) {
                shutdown();
            }
        });
        return started;
    }

    /**
     * Shuts down every consumer, and every one still joining or closing, without waiting for the others. Searches and
     * checks only list and look up, so they hold no consumer. The messages that no {@link #next()} yielded stay
     * uncounted in their consumers, so the close of a log stores nothing past them.
     */
    private List<CompletableFuture<Closed>> takeForShutdown() {
        if (nextSearch != null) {
            nextSearch.cancel(false);
        }
        List<CompletableFuture<Closed>> closing = new ArrayList<>();
        logs.forEach(source -> closing.add(shutDown(source.origin, source.stream, source.consumer)));
        joins.values()
                .forEach(join -> closing.add(join.thenCompose(joined -> joined.consumer == null
                        ? CompletableFuture.completedFuture(null)
                        : shutDown(GeoOrigin.shadow(joined.shadow.origin()), joined.shadow.name(), joined.consumer))));
        closing.addAll(removing.values());
        logs.clear();
        failures.clear();
        joins.clear();
        removing.clear();
        lastYielded = null;
        return closing;
    }

    /** Ends the shutdown with the first failure, that of the topic in this cluster first. */
    private void finishShutdown(List<CompletableFuture<Closed>> closing, CompletableFuture<Void> result) {
        List<Closed> failed = closing.stream()
                .map(CompletableFuture::join)
                .filter(outcome -> outcome != null && outcome.error != null)
                .toList();
        for (Closed outcome : failed) {
            log.warn(
                    "Failed to shut down the consumer of stream: {} of origin: {} of geo consumer: {}. {}",
                    outcome.stream,
                    outcome.origin,
                    name,
                    outcome.error.getMessage());
        }
        Throwable failure = failed.stream()
                .filter(outcome -> outcome.origin.isLocal())
                .findFirst()
                .or(() -> failed.stream().findFirst())
                .map(Closed::error)
                .orElse(null);
        synchronized (this) {
            phase = Phase.CLOSED;
        }
        timer.shutdownNow();
        log.info("Geo consumer: {} has been shut down.", name);
        ReaderSupport.complete(result, failure);
    }

    private CompletableFuture<Optional<LogConsumer>> openLocal() {
        if (!sources.readsLocal()) {
            return catalog.names().thenApply(found -> {
                synchronized (this) {
                    names = found;
                }
                return Optional.empty();
            });
        }
        return catalog.findLocal().thenCompose(found -> {
            if (found.shadowOrigin().isPresent()) {
                log.error(
                        "Stream: {} is the shadow stream of origin: {}. A geo consumer reads the stream of the topic in"
                                + " this cluster, and finds its shadows itself.",
                        found.names().stream(),
                        found.shadowOrigin().get());
                throw refusal(
                        IggyErrorCode.INVALID_CONFIGURATION,
                        "Stream " + found.names().stream() + " is a shadow stream");
            }
            if (!found.geo()) {
                log.error(
                        "Topic: {} of stream: {} is not a geo topic, so it has no shadow topics.",
                        found.names().topic(),
                        found.names().stream());
                throw refusal(
                        IggyErrorCode.INVALID_CONFIGURATION,
                        "Topic " + found.names().topic() + " is not a geo topic");
            }
            synchronized (this) {
                names = found.names();
            }
            return catalog.openLocal().thenApply(Optional::of);
        });
    }

    private CompletableFuture<Void> adopt(Optional<LogConsumer> local) {
        synchronized (this) {
            local.ifPresent(consumer -> addLog(GeoOrigin.local(), names.stream(), names.topic(), consumer));
        }
        return sources.readsShadows() ? search() : CompletableFuture.completedFuture(null);
    }

    /** Looks up the names, lists the streams and applies what it found. It never fails. */
    private CompletableFuture<Void> search() {
        Set<String> open;
        Set<String> skipped;
        synchronized (this) {
            if (closing()) {
                return CompletableFuture.completedFuture(null);
            }
            long now = System.nanoTime();
            open = logs.stream()
                    .filter(source -> source.origin.isShadow())
                    .map(source -> source.stream)
                    .collect(Collectors.toSet());
            skipped = new HashSet<>(joins.keySet());
            skipped.addAll(removing.keySet());
            refused.forEach((shadow, refusal) -> {
                if (refusal.retryAt - now > 0) {
                    skipped.add(shadow);
                }
            });
        }
        return attempt(catalog::names)
                .thenCompose(
                        found -> catalog.shadowStreams().thenApply(listed -> listing(found, listed, open, skipped)))
                .handleAsync(
                        (listing, error) -> {
                            applySearch(listing, error);
                            return null;
                        },
                        timer);
    }

    private static Listing listing(TopicNames names, List<ShadowStream> listed, Set<String> open, Set<String> skipped) {
        List<ShadowStream> shadows = listed.stream()
                .filter(shadow -> shadow.name().equals(shadowStreamName(shadow.origin(), names.stream())))
                .toList();
        Set<String> shadowNames = shadows.stream().map(ShadowStream::name).collect(Collectors.toSet());
        List<String> gone =
                open.stream().filter(shadow -> !shadowNames.contains(shadow)).toList();
        List<ShadowStream> fresh = shadows.stream()
                .filter(shadow -> !open.contains(shadow.name()) && !skipped.contains(shadow.name()))
                .toList();
        return new Listing(names, shadowNames, fresh, gone);
    }

    private void applySearch(Listing listing, Throwable error) {
        Handover handover;
        synchronized (this) {
            if (closing()) {
                return;
            }
            if (error != null) {
                if (!listingFailed) {
                    Throwable cause = unwrap(error);
                    log.warn(
                            "Geo consumer: {} cannot list the streams to find the shadow topics. {}",
                            name,
                            cause.getMessage());
                    errors.addLast(GeoReadException.ofConsumer(cause));
                }
                listingFailed = true;
            } else {
                listingFailed = false;
                listed = listing.listed;
                refused.keySet().retainAll(listing.listed);
                for (String shadow : listing.gone) {
                    shadowLog(shadow).ifPresent(this::dropShadow);
                }
                refreshNames(listing.names);
                // A reader that owns no partition never reads, so only a check finds that its topic is gone while
                // another topic keeps the shadow stream.
                for (TopicLog source : logs) {
                    if (source.origin.isShadow() && !source.checking) {
                        check(source);
                    }
                }
                for (ShadowStream shadow : listing.fresh) {
                    join(shadow, names.topic());
                }
            }
            nextSearch = timer.schedule(
                    () -> {
                        search();
                    },
                    discoveryNanos,
                    TimeUnit.NANOSECONDS);
            handover = deliver();
        }
        handover.run();
    }

    /**
     * Keeps the names that a search found, which change when the builder named the stream or the topic by its id. A
     * shadow stream can hold the topic under both names, so each reader of the old name stops, and a later search
     * opens the new one.
     */
    private void refreshNames(TopicNames found) {
        if (found.equals(names)) {
            return;
        }
        log.info(
                "Geo consumer: {} finds the stream: {} and the topic: {} under new names.",
                name,
                found.stream(),
                found.topic());
        names = found;
        for (TopicLog source : List.copyOf(logs)) {
            if (source.origin.isLocal()) {
                source.stream = found.stream();
            } else if (!source.topic.equals(found.topic())) {
                dropShadow(source);
            }
        }
    }

    /** Opens the consumer of the topic in {@code shadow}, which joins its group there, when the stream holds it. */
    private void join(ShadowStream shadow, String topicName) {
        CompletableFuture<Joined> join = attempt(() -> catalog.holdsTopic(shadow.name(), topicName))
                .thenCompose(holds -> holds
                        ? catalog.openShadow(shadow.name(), topicName)
                                .thenApply(consumer -> new Joined(shadow, topicName, consumer, null))
                        : CompletableFuture.completedFuture(new Joined(shadow, topicName, null, null)))
                .handle((joined, error) -> {
                    if (error == null) {
                        return joined;
                    }
                    Throwable cause = unwrap(error);
                    return namesMissingLog(cause)
                            ? new Joined(shadow, topicName, null, null)
                            : new Joined(shadow, topicName, null, cause);
                });
        joins.put(shadow.name(), join);
        join.thenAcceptAsync(this::applyJoin, timer);
    }

    private void applyJoin(Joined joined) {
        Handover handover;
        synchronized (this) {
            // A shutdown that started took the join and shuts its consumer down.
            if (closing()) {
                return;
            }
            joins.remove(joined.shadow.name());
            GeoOrigin origin = GeoOrigin.shadow(joined.shadow.origin());
            if (joined.consumer != null && !matchesLatestSearch(joined)) {
                log.info(
                        "Geo consumer: {} stops the reader of the shadow stream: {} of origin: {}, which a search"
                                + " during its join found renamed or gone.",
                        name,
                        joined.shadow.name(),
                        joined.shadow.origin());
                retire(origin, joined.shadow.name(), joined.consumer);
            } else if (joined.consumer != null) {
                refused.remove(joined.shadow.name());
                log.info(
                        "Geo consumer: {} reads the shadow stream: {} of origin: {}.",
                        name,
                        joined.shadow.name(),
                        joined.shadow.origin());
                addLog(origin, joined.shadow.name(), joined.topic, joined.consumer);
            } else if (joined.refusal != null) {
                refuse(joined.shadow, joined.refusal);
            }
            handover = deliver();
        }
        handover.run();
    }

    /** Whether the latest search still lists the shadow stream of {@code joined} and names its topic. */
    private boolean matchesLatestSearch(Joined joined) {
        return listed.contains(joined.shadow.name()) && joined.topic.equals(names.topic());
    }

    /** Reports the first refusal of {@code shadow}, and tries it again after a backoff that grows with each one. */
    private void refuse(ShadowStream shadow, Throwable error) {
        Refused refusal = refused.computeIfAbsent(shadow.name(), ignored -> new Refused());
        if (refusal.attempts == 0) {
            log.warn(
                    "Geo consumer: {} cannot read the shadow stream: {} of origin: {}. {}",
                    name,
                    shadow.name(),
                    shadow.origin(),
                    error.getMessage());
            errors.addLast(new GeoReadException(GeoOrigin.shadow(shadow.origin()), shadow.name(), error));
        }
        refusal.attempts++;
        long backoff = 1L << Math.min(refusal.attempts - 1, MAX_REFUSAL_BACKOFF_STEPS);
        refusal.retryAt = System.nanoTime() + discoveryNanos * backoff;
    }

    /**
     * Whether the shadow stream of {@code source} still holds its topic. An error other than a missing one counts as
     * holding it. Only a missing error that the log reported before the check started is reported or dropped by it.
     */
    private void check(TopicLog source) {
        source.checking = true;
        GeoReadException reported = source.missing;
        attempt(() -> catalog.holdsTopic(source.stream, source.topic))
                .handle((holds, error) -> error == null ? holds : !namesMissingLog(unwrap(error)))
                .thenAcceptAsync(holds -> applyCheck(source, reported, holds), timer);
    }

    private void applyCheck(TopicLog source, GeoReadException reported, boolean holdsTopic) {
        Handover handover;
        synchronized (this) {
            if (closing()) {
                return;
            }
            source.checking = false;
            if (!logs.contains(source)) {
                return;
            }
            if (!holdsTopic) {
                dropShadow(source);
            } else if (reported != null) {
                errors.addLast(reported);
                source.missing = null;
            } else {
                return;
            }
            handover = deliver();
        }
        handover.run();
    }

    private Optional<TopicLog> shadowLog(String shadow) {
        return logs.stream()
                .filter(candidate -> candidate.origin.isShadow() && candidate.stream.equals(shadow))
                .findFirst();
    }

    /** Stops reading the shadow log {@code source}, whose stream or topic is gone or renamed. */
    private void dropShadow(TopicLog source) {
        int index = logs.indexOf(source);
        logs.remove(index);
        if (index < turn) {
            turn--;
        }
        failures.removeIf(entry -> entry.source == source);
        if (lastYielded == source) {
            lastYielded = null;
        }
        if (source.pending != null) {
            source.pending.cancel(false);
            source.pending = null;
        }
        log.info(
                "Geo consumer: {} stops reading the topic: {} of the shadow stream: {} of origin: {}.",
                name,
                source.topic,
                source.stream,
                source.origin);
        retire(source.origin, source.stream, source.consumer);
    }

    /** Shuts down the reader of a shadow stream, which is not joined again before it has left its group. */
    private void retire(GeoOrigin origin, String shadow, LogConsumer consumer) {
        CompletableFuture<Closed> closing = shutDown(origin, shadow, consumer);
        removing.put(shadow, closing);
        closing.thenAcceptAsync(this::applyClosed, timer);
    }

    private void applyClosed(Closed outcome) {
        Handover handover;
        synchronized (this) {
            if (closing()) {
                return;
            }
            removing.remove(outcome.stream);
            if (outcome.error == null) {
                return;
            }
            log.warn(
                    "Geo consumer: {} failed to shut down the consumer of the gone shadow stream: {} of origin: {}. {}",
                    name,
                    outcome.stream,
                    outcome.origin,
                    outcome.error.getMessage());
            errors.addLast(new GeoReadException(outcome.origin, outcome.stream, outcome.error));
            handover = deliver();
        }
        handover.run();
    }

    private void addLog(GeoOrigin origin, String streamName, String topicName, LogConsumer consumer) {
        logs.add(new TopicLog(nextKey++, origin, streamName, topicName, consumer));
    }

    /**
     * Hands the first error over to the caller that waits, or takes a message from the logs in turn order without
     * waiting. Only when every log came back empty does it wait on the idle logs. The caller runs the returned handover
     * after it leaves the lock.
     */
    private Handover deliver() {
        if (waiting == null || waiting.isDone()) {
            return Handover.NONE;
        }
        if (!errors.isEmpty()) {
            return handOver(null, errors.pollFirst());
        }
        Failed failed = failures.pollFirst();
        if (failed != null) {
            takeTurn(failed.source);
            return handOver(null, failed.error);
        }
        int count = logs.size();
        for (int step = 0; step < count; step++) {
            int index = (turn + step) % count;
            TopicLog source = logs.get(index);
            Handover taken = source.missing != null ? null : take(source, index);
            if (taken != null) {
                return taken;
            }
        }
        awaitIdleLogs();
        return Handover.NONE;
    }

    private void awaitIdleLogs() {
        for (TopicLog source : logs) {
            if (source.pending == null && source.missing == null) {
                await(source);
            }
        }
    }

    /** Hands the next message of {@code source}, at {@code index} in the logs, over, or returns null when it has none. */
    private Handover take(TopicLog source, int index) {
        Optional<ReceivedMessage> message;
        try {
            message = source.consumer.poll();
        } catch (RuntimeException error) {
            turn = index + 1;
            return handOver(null, new GeoReadException(source.origin, source.stream, error));
        }
        if (message.isEmpty()) {
            return null;
        }
        turn = index + 1;
        lastYielded = source;
        return handOver(yielded(source, message.get()), null);
    }

    /** Claims the future of the caller for {@code message} or {@code error}, so that no cancel can drop it. */
    private Handover handOver(GeoReceivedMessage message, Throwable error) {
        Pending future = waiting;
        waiting = null;
        future.claimed = true;
        return new Handover(future, message, error);
    }

    /** A log that yields passes the turn to the log after it. */
    private void takeTurn(TopicLog source) {
        turn = logs.indexOf(source) + 1;
    }

    private GeoReceivedMessage yielded(TopicLog source, ReceivedMessage message) {
        GeoCheckpoint checkpoint = new GeoCheckpoint(source.origin, message.checkpoint(), this, source.key);
        return new GeoReceivedMessage(
                source.origin, message.partitionId(), message.message(), checkpoint, message.endsBatch());
    }

    /** Waits until {@code source} holds a message. The wait hands nothing over, so it can outlast the caller. */
    private void await(TopicLog source) {
        CompletableFuture<Void> arrival = attempt(source.consumer::awaitHeld);
        source.pending = arrival;
        arrival.whenCompleteAsync((ignored, error) -> arrived(source, arrival), timer);
    }

    private void arrived(TopicLog source, CompletableFuture<Void> arrival) {
        Handover handover;
        synchronized (this) {
            if (closing()) {
                return;
            }
            accept(source, arrival);
            handover = deliver();
        }
        handover.run();
    }

    /** Takes the end of a wait of {@code source}. A cancelled wait leaves the log idle. */
    private void accept(TopicLog source, CompletableFuture<Void> arrival) {
        if (source.pending != arrival || !logs.contains(source)) {
            return;
        }
        source.pending = null;
        try {
            arrival.join();
        } catch (CancellationException cancelled) {
            return;
        } catch (CompletionException failed) {
            Throwable cause = unwrap(failed);
            if (cause instanceof CancellationException) {
                return;
            }
            GeoReadException error = new GeoReadException(source.origin, source.stream, cause);
            // A node that did not apply a new shadow yet answers not found too, so a check after the next search
            // decides whether the shadow is gone. The log reads nothing until then, so it cannot spin.
            if (source.origin.isShadow() && namesMissingLog(cause)) {
                log.debug(
                        "Geo consumer: {} checks the shadow stream: {} after its next search. {}",
                        name,
                        source.stream,
                        cause.getMessage());
                source.missing = error;
                return;
            }
            failures.addLast(new Failed(source, error));
        }
    }

    /**
     * Under {@code CommitAfter.PROCESSING}, the message that the consumer yielded last counts once the consumer is asked
     * for the next one, also when its log does not get the first turn. Every removal of a log clears it.
     */
    private void countLastYielded() {
        if (lastYielded != null) {
            lastYielded.consumer.countUncounted();
            lastYielded = null;
        }
    }

    private synchronized Optional<LogConsumer> consumerOf(GeoCheckpoint checkpoint) {
        // Every geo consumer numbers its logs from zero, so the key alone could name a log of another consumer.
        if (checkpoint.owner() != this) {
            return Optional.empty();
        }
        return logs.stream()
                .filter(source -> source.key == checkpoint.log())
                .map(source -> source.consumer)
                .findFirst();
    }

    private boolean closing() {
        return phase == Phase.CLOSING || phase == Phase.CLOSED;
    }

    private static CompletableFuture<Closed> shutDown(GeoOrigin origin, String streamName, LogConsumer consumer) {
        return attempt(consumer::shutdown)
                .handle((ignored, error) -> new Closed(origin, streamName, error == null ? null : unwrap(error)));
    }

    /** A future of {@code call}, which fails with what {@code call} throws. */
    private static <T> CompletableFuture<T> attempt(Supplier<CompletableFuture<T>> call) {
        try {
            return call.get();
        } catch (RuntimeException error) {
            return CompletableFuture.failedFuture(error);
        }
    }

    static String shadowStreamName(String origin, String streamName) {
        return SHADOW_STREAM_PREFIX + origin + "_" + streamName;
    }

    /** Whether {@code error} says that the stream or the topic of a log does not exist. */
    static boolean namesMissingLog(Throwable error) {
        Throwable cause = error instanceof ReadException ? error.getCause() : error;
        return cause instanceof IggyServerException server && MISSING_LOG_CODES.contains(server.getErrorCode());
    }

    static IggyValidationException refusal(IggyErrorCode code, String reason) {
        return new IggyValidationException(code, code.getCode(), reason, Optional.empty(), Optional.empty());
    }

    private static IggyValidationException notYielded() {
        return refusal(IggyErrorCode.INVALID_COMMAND, "No log of this consumer yielded the checkpoint");
    }

    private enum Phase {
        STARTING,
        READY,
        CLOSING,
        CLOSED
    }

    /** One topic that the geo consumer reads, through its own consumer. */
    private static final class TopicLog {
        private final long key;
        private final GeoOrigin origin;
        // The name of the topic that a shadow reader opened, which a rename of the topic in this cluster leaves behind.
        private final String topic;
        private final LogConsumer consumer;
        // The stream of the topic: the stream of the consumer, renamed with it, or a shadow stream.
        private String stream;
        // The wait for a message of an idle log.
        private CompletableFuture<Void> pending;
        // The error of a shadow log that reported its stream or topic missing. It reads nothing until a check after the
        // next search drops it when it is gone, or reports this error.
        private GeoReadException missing;
        private boolean checking;

        private TopicLog(long key, GeoOrigin origin, String stream, String topic, LogConsumer consumer) {
            this.key = key;
            this.origin = origin;
            this.stream = stream;
            this.topic = topic;
            this.consumer = consumer;
        }
    }

    /** An error of a log. */
    private record Failed(TopicLog source, GeoReadException error) {}

    /** How the join of one shadow topic ended: opened, refused, or absent with neither. */
    private record Joined(ShadowStream shadow, String topic, LogConsumer consumer, Throwable refusal) {}

    private record Closed(GeoOrigin origin, String stream, Throwable error) {}

    /** What one search for shadow topics found. */
    private record Listing(TopicNames names, Set<String> listed, List<ShadowStream> fresh, List<String> gone) {}

    private static final class Refused {
        private int attempts;
        private long retryAt;
    }

    /**
     * The future of a {@link #next()}. Once {@link #handOver} claims it for a result, which the log of a message already
     * counts as yielded, only that result completes it: a later cancel, timeout or completion of the caller returns
     * false. Before that claim, the caller takes it back.
     */
    private final class Pending extends CompletableFuture<GeoReceivedMessage> {
        // Guarded by the consumer.
        private boolean claimed;

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return release() && super.cancel(mayInterruptIfRunning);
        }

        @Override
        public boolean complete(GeoReceivedMessage value) {
            return release() && super.complete(value);
        }

        @Override
        public boolean completeExceptionally(Throwable error) {
            return release() && super.completeExceptionally(error);
        }

        private boolean release() {
            synchronized (IggyGeoConsumer.this) {
                if (claimed) {
                    return false;
                }
                claimed = true;
                if (waiting == this) {
                    waiting = null;
                }
                return true;
            }
        }

        private void handOver(GeoReceivedMessage message, Throwable error) {
            if (error == null) {
                super.complete(message);
            } else {
                super.completeExceptionally(error);
            }
        }
    }

    /** The completion of the future of a caller, which runs after the lock is left. */
    private record Handover(Pending future, GeoReceivedMessage message, Throwable error) {
        private static final Handover NONE = new Handover(null, null, null);

        void run() {
            if (future != null) {
                future.handOver(message, error);
            }
        }
    }
}
