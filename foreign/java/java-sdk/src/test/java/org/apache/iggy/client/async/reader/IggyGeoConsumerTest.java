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

import org.apache.iggy.client.async.reader.FakeGeoCatalog.Log;
import org.apache.iggy.client.async.reader.LogCatalog.ShadowStream;
import org.apache.iggy.exception.IggyClientException;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.PollingStrategy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeGeoCatalog.STREAM;
import static org.apache.iggy.client.async.reader.FakeGeoCatalog.TOPIC;
import static org.apache.iggy.client.async.reader.FakeGeoCatalog.readError;
import static org.apache.iggy.client.async.reader.FakeGeoCatalog.serverError;
import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.apache.iggy.client.async.reader.PartitionReaderStoredOffsetTest.await;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The geo consumer reads the topic in this cluster and its shadow topics as one consumer. */
class IggyGeoConsumerTest {
    private static final Duration DISCOVERY = Duration.ofMillis(50);
    private static final GeoOrigin DC_B = GeoOrigin.shadow("dc-b");
    private static final GeoOrigin DC_C = GeoOrigin.shadow("dc-c");

    @Test
    void givenMessagesInTheLocalTopicAndAShadowWhenConsumingShouldTakeTurnsAndNameEachOrigin() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        catalog.local.offer(0, 1);
        catalog.shadow("dc-b").offer(10, 11);

        List<GeoOrigin> origins = new ArrayList<>();
        for (int message = 0; message < 4; message++) {
            GeoReceivedMessage received = next(consumer);
            assertThat(received.checkpoint().origin()).isEqualTo(received.origin());
            origins.add(received.origin());
        }

        assertThat(origins).containsExactly(GeoOrigin.local(), DC_B, GeoOrigin.local(), DC_B);
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local(), DC_B);
        shutdown(consumer);
    }

    @Test
    void givenOneSilentLogWhenTheOtherHasMessagesShouldHandThemOverWithoutWaiting() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        catalog.shadow("dc-b").offer(10, 11, 12);

        for (long offset = 10; offset < 13; offset++) {
            GeoReceivedMessage received = next(consumer);
            assertThat(received.origin()).isEqualTo(DC_B);
            assertThat(received.checkpoint().checkpoint().offset()).hasToString(Long.toString(offset));
        }
        assertThat(catalog.local.awaits.get()).as("no wait on the idle log").isZero();
        shutdown(consumer);
    }

    @Test
    void givenMessagesThatNoNextYieldedWhenShuttingDownShouldLeaveThemUntakenInTheirLogs() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        Log shadow = catalog.shadow("dc-b");
        catalog.local.offer(0, 1, 2);
        shadow.offer(10, 11);

        assertThat(offset(next(consumer))).isZero();
        shutdown(consumer);

        assertThat(catalog.local.handedOver).containsExactly(0L);
        assertThat(shadow.handedOver).isEmpty();
    }

    /** A cancel that loses the race with a handover returns false, and the future completes with the message. */
    @Test
    void givenCancelsThatRaceHandoversWhenConsumingShouldYieldEveryMessageOnce() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);

        for (long offset = 0; offset < 200; offset++) {
            CompletableFuture<GeoReceivedMessage> next = consumer.next();
            long offered = offset;
            CompletableFuture<Void> offering = CompletableFuture.runAsync(() -> catalog.local.offer(offered));
            boolean cancelled = next.cancel(false);
            offering.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            GeoReceivedMessage received =
                    cancelled ? next(consumer) : next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(offset(received)).isEqualTo(offset);
        }
        assertThat(catalog.local.held()).isZero();
        shutdown(consumer);
    }

    @Test
    void givenAFailedSeekOfALogWhenAskedAgainShouldYieldTheMessagesThatTheLogHolds() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        Log shadow = catalog.shadow("dc-b");
        shadow.offer(10, 11);
        assertThat(offset(next(consumer))).isEqualTo(10);
        IggyServerException refused = serverError(IggyErrorCode.ERROR);
        shadow.seekReply = CompletableFuture.failedFuture(refused);

        assertThatThrownBy(() ->
                        consumer.seek(DC_B, 1, PollingStrategy.first()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCause(refused);

        assertThat(offset(next(consumer))).isEqualTo(11);
        shutdown(consumer);
    }

    @Test
    void givenIdleLogsWhenAskedForAMessageShouldWaitUntilALogHasOne() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);

        CompletableFuture<GeoReceivedMessage> next = consumer.next();
        TimeUnit.MILLISECONDS.sleep(100);
        assertThat(next).isNotDone();
        catalog.shadow("dc-b").offer(5);

        assertThat(next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).origin()).isEqualTo(DC_B);
        shutdown(consumer);
    }

    /** A read of another log that ends while nobody waits would hand its message over before it is asked for. */
    @Test
    void givenAMessageHandedOverWhenAnotherLogGetsOneLaterShouldLeaveItInThatLogUntilAskedFor() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        CompletableFuture<GeoReceivedMessage> first = consumer.next();
        catalog.shadow("dc-b").offer(10);
        assertThat(first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).origin())
                .isEqualTo(DC_B);

        catalog.local.offer(0);

        assertThat(catalog.local.held()).isEqualTo(1);
        assertThat(next(consumer).origin()).isEqualTo(GeoOrigin.local());
        assertThat(catalog.local.held()).isZero();
        shutdown(consumer);
    }

    @Test
    void givenACancelledNextWhenAskedAgainShouldHandTheMessageOverOnce() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        CompletableFuture<GeoReceivedMessage> cancelled = consumer.next();

        assertThat(cancelled.cancel(false)).isTrue();
        catalog.local.offer(3);

        assertThat(next(consumer).checkpoint().checkpoint().offset()).hasToString("3");
        shutdown(consumer);
    }

    @Test
    void givenAShadowThatAppearsAfterTheBuildWhenTheNextSearchRunsShouldReadItWithoutARestart() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local());

        catalog.addShadow("dc-b");
        await(() -> catalog.shadow("dc-b") != null);
        catalog.shadow("dc-b").offer(7);

        assertThat(next(consumer).origin()).isEqualTo(DC_B);
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local(), DC_B);
        shutdown(consumer);
    }

    @Test
    void givenAShadowStreamWithoutTheTopicWhenTheTopicArrivesShouldReadItFromALaterSearch() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        String stream = IggyGeoConsumer.shadowStreamName("dc-b", STREAM);
        catalog.holding.remove(stream);
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        TimeUnit.MILLISECONDS.sleep(DISCOVERY.toMillis() * 3);
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local());

        catalog.holding.add(stream);

        await(() -> consumer.origins().contains(DC_B));
        assertThat(consumer.origins()).contains(DC_B);
        shutdown(consumer);
    }

    @Test
    void givenAShadowWhoseOriginIsRetiredWhenTheNextSearchRunsShouldStopReadingIt() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        catalog.addShadow("dc-c");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 3);
        Log retired = catalog.shadow("dc-b");

        catalog.removeShadow("dc-b");

        await(() -> retired.shutdowns.get() == 1);
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local(), DC_C);
        catalog.shadow("dc-c").offer(1);
        assertThat(next(consumer).origin()).isEqualTo(DC_C);
        shutdown(consumer);
    }

    @Test
    void givenAShadowThatIsGoneWhenItsConsumerReportsItMissingShouldDropItQuietlyAndReadTheOthers() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        Log gone = catalog.shadow("dc-b");
        // The listing still holds the stream, but it no longer holds the topic.
        catalog.holding.remove(IggyGeoConsumer.shadowStreamName("dc-b", STREAM));
        gone.fail(readError(IggyErrorCode.TOPIC_NAME_NOT_FOUND));

        CompletableFuture<GeoReceivedMessage> next = consumer.next();
        await(() -> gone.shutdowns.get() == 1);
        catalog.local.offer(4);

        assertThat(next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).origin()).isEqualTo(GeoOrigin.local());
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local());
        shutdown(consumer);
    }

    @Test
    void givenAShadowThatStillHoldsTheTopicWhenItsConsumerReportsItMissingShouldReportTheErrorAfterTheSearch()
            throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        catalog.shadow("dc-b").fail(readError(IggyErrorCode.STREAM_NAME_NOT_FOUND));

        GeoReadException error = nextError(consumer);

        assertThat(error.origin()).contains(DC_B);
        assertThat(error.stream()).contains(IggyGeoConsumer.shadowStreamName("dc-b", STREAM));
        assertThat(error.getCause()).isInstanceOf(ReadException.class);
        catalog.shadow("dc-b").offer(9);
        assertThat(next(consumer).origin()).isEqualTo(DC_B);
        shutdown(consumer);
    }

    @Test
    void givenAnErrorOfALogWhenSeekingItsPartitionShouldNameItsOriginAndSeekItsLog() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        catalog.shadow("dc-b").fail(readError(IggyErrorCode.HISTORY_UNAVAILABLE));

        GeoReadException error = nextError(consumer);
        consumer.seek(error.origin().orElseThrow(), 1, PollingStrategy.first())
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(catalog.shadow("dc-b").seeks).containsExactly(1L);
        assertThat(catalog.local.seeks).isEmpty();
        assertThatThrownBy(() ->
                        consumer.seek(DC_C, 1, PollingStrategy.first()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .cause()
                .isInstanceOfSatisfying(
                        IggyValidationException.class,
                        refused -> assertThat(refused.getErrorCode()).isEqualTo(IggyErrorCode.INVALID_COMMAND));
        shutdown(consumer);
    }

    @Test
    void givenMessagesOfTwoLogsWhenCommittingAndMarkingThemShouldReachTheLogThatYieldedEach() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        Log shadow = catalog.shadow("dc-b");
        catalog.local.offer(0);
        shadow.offer(20);

        GeoReceivedMessage local = next(consumer);
        GeoReceivedMessage remote = next(consumer);
        consumer.commit(local.checkpoint()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        consumer.mark(remote.checkpoint()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(catalog.local.commits).containsExactly(local.checkpoint().checkpoint());
        assertThat(shadow.marks).containsExactly(remote.checkpoint().checkpoint());
        assertThat(catalog.local.marks).isEmpty();
        assertThat(shadow.commits).isEmpty();
        shutdown(consumer);
    }

    @Test
    void givenACheckpointOfAShadowThatIsGoneWhenCommittingShouldRefuseIt() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        catalog.shadow("dc-b").offer(20);
        GeoReceivedMessage received = next(consumer);

        catalog.removeShadow("dc-b");
        await(() -> !consumer.origins().contains(DC_B));

        assertThatThrownBy(() -> consumer.commit(received.checkpoint()).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .cause()
                .isInstanceOfSatisfying(
                        IggyValidationException.class,
                        refused -> assertThat(refused.getErrorCode()).isEqualTo(IggyErrorCode.INVALID_COMMAND));
        shutdown(consumer);
    }

    @Test
    void givenOnlyTheLastLogHasMessagesWhenConsumingShouldCountEachMessageInTheLogThatYieldedIt() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        Log shadow = catalog.shadow("dc-b");
        shadow.offer(1);
        catalog.local.offer(0);
        next(consumer);
        GeoReceivedMessage second = next(consumer);
        Log secondLog = second.origin().isLocal() ? catalog.local : shadow;
        Log firstLog = secondLog == shadow ? catalog.local : shadow;
        int firstCounted = firstLog.counted.get();

        consumer.next();

        assertThat(secondLog.counted.get()).isPositive();
        assertThat(firstLog.counted.get()).isEqualTo(firstCounted);
        shutdown(consumer);
    }

    @Test
    void givenLocalOnlyWhenShadowsExistShouldReadTheLocalTopicAndNeverListTheStreams() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.LOCAL_ONLY);
        TimeUnit.MILLISECONDS.sleep(DISCOVERY.toMillis() * 3);

        assertThat(catalog.listings.get()).isZero();
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local());
        shutdown(consumer);
    }

    @Test
    void givenShadowsOnlyWhenTheLocalTopicExistsShouldReadOnlyTheShadows() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        // A shadow stream as the stream of the consumer is refused only when it reads the topic in this cluster.
        catalog.localGeo = false;
        IggyGeoConsumer consumer = started(catalog, GeoSources.SHADOWS_ONLY);
        await(() -> consumer.origins().size() == 1);
        catalog.local.offer(0);
        catalog.shadow("dc-b").offer(10);

        assertThat(next(consumer).origin()).isEqualTo(DC_B);
        assertThat(catalog.localOpens.get()).isZero();
        assertThat(consumer.origins()).containsExactly(DC_B);
        shutdown(consumer);
    }

    @Test
    void givenAShadowThatRefusesTheUserWhenSearchingShouldReportItOnceAndReadTheOthers() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        catalog.addShadow("dc-c");
        catalog.refusals.put(IggyGeoConsumer.shadowStreamName("dc-b", STREAM), serverError(IggyErrorCode.UNAUTHORIZED));
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);

        GeoReadException error = nextError(consumer);
        assertThat(error.origin()).contains(DC_B);
        int listings = catalog.listings.get();
        await(() -> catalog.listings.get() >= listings + 3);
        catalog.shadow("dc-c").offer(1);

        assertThat(next(consumer).origin()).isEqualTo(DC_C);
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local(), DC_C);
        shutdown(consumer);
    }

    @Test
    void givenAListingThatKeepsFailingWhenSearchingShouldReportItOnceAndReadTheLocalTopic() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.listingFailure = serverError(IggyErrorCode.UNAUTHORIZED);
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);

        GeoReadException error = nextError(consumer);
        assertThat(error.origin()).isEmpty();
        assertThat(error.getCause()).isInstanceOf(IggyServerException.class);
        int listings = catalog.listings.get();
        await(() -> catalog.listings.get() >= listings + 3);
        catalog.local.offer(0);

        assertThat(next(consumer).origin()).isEqualTo(GeoOrigin.local());
        shutdown(consumer);
    }

    @Test
    void givenAConsumerOfTwoLogsWhenShuttingDownShouldShutDownEachAndRefuseLaterReads() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        CompletableFuture<GeoReceivedMessage> waiting = consumer.next();

        shutdown(consumer);

        assertThat(catalog.local.shutdowns.get()).isEqualTo(1);
        assertThat(catalog.shadow("dc-b").shutdowns.get()).isEqualTo(1);
        assertThatThrownBy(() -> waiting.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyClientException.class);
        assertThatThrownBy(() -> consumer.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(IggyClientException.class);
        shutdown(consumer);
    }

    @Test
    void givenFailedShutdownsWhenShuttingDownShouldReturnTheFailureOfTheLocalTopicFirst() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        IggyServerException localFailure = serverError(IggyErrorCode.UNAUTHORIZED);
        catalog.shadow("dc-b").shutdownReply = CompletableFuture.failedFuture(serverError(IggyErrorCode.ERROR));
        catalog.local.shutdownReply = CompletableFuture.failedFuture(localFailure);

        assertThatThrownBy(() -> consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .hasCause(localFailure);
    }

    @Test
    void givenAGoneShadowWhoseConsumerFailsToShutDownWhenItIsDroppedShouldReportTheFailure() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        catalog.shadow("dc-b").shutdownReply = CompletableFuture.failedFuture(serverError(IggyErrorCode.ERROR));

        catalog.removeShadow("dc-b");

        GeoReadException error = nextError(consumer);
        assertThat(error.origin()).contains(DC_B);
        shutdown(consumer);
    }

    @Test
    void givenAStreamRenamedAfterTheBuildWhenTheNextSearchRunsShouldReadTheShadowsOfItsNewName() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        catalog.names = new LogCatalog.TopicNames("sales", TOPIC);
        // A shadow of the old name is not a shadow of the stream any longer.
        catalog.shadows = List.of(new ShadowStream(IggyGeoConsumer.shadowStreamName("dc-c", STREAM), "dc-c"));
        catalog.holding.add(IggyGeoConsumer.shadowStreamName("dc-c", STREAM));

        catalog.addShadow("dc-b");

        await(() -> consumer.origins().contains(DC_B));
        TimeUnit.MILLISECONDS.sleep(DISCOVERY.toMillis() * 2);
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local(), DC_B);
        assertThat(catalog.opened).containsOnlyKeys(IggyGeoConsumer.shadowStreamName("dc-b", "sales"));
        shutdown(consumer);
    }

    @Test
    void givenAJoinInFlightWhenASearchFindsTheStreamRenamedShouldCloseItsReaderBeforeItYields() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        String oldShadow = IggyGeoConsumer.shadowStreamName("dc-b", STREAM);
        CompletableFuture<Void> gate = new CompletableFuture<>();
        catalog.openGates.put(oldShadow, gate);
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> catalog.shadow("dc-b") != null);
        Log stale = catalog.shadow("dc-b");
        stale.offer(10);

        catalog.names = new LogCatalog.TopicNames("sales", TOPIC);
        int listings = catalog.listings.get();
        await(() -> catalog.listings.get() >= listings + 3);
        gate.complete(null);

        await(() -> stale.shutdowns.get() == 1);
        catalog.local.offer(0);
        assertThat(next(consumer).origin()).isEqualTo(GeoOrigin.local());
        assertThat(stale.handedOver).isEmpty();
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local());
        shutdown(consumer);
    }

    @Test
    void givenACheckpointOfAnotherGeoConsumerWhenCommittingOrMarkingShouldRefuseIt() throws Exception {
        FakeGeoCatalog yieldingCatalog = new FakeGeoCatalog();
        FakeGeoCatalog otherCatalog = new FakeGeoCatalog();
        IggyGeoConsumer yielding = started(yieldingCatalog, GeoSources.LOCAL_ONLY);
        IggyGeoConsumer other = started(otherCatalog, GeoSources.LOCAL_ONLY);
        yieldingCatalog.local.offer(0);
        GeoCheckpoint checkpoint = next(yielding).checkpoint();

        assertInvalidCommand(other.commit(checkpoint));
        assertInvalidCommand(other.mark(checkpoint));

        assertThat(otherCatalog.local.commits).isEmpty();
        assertThat(otherCatalog.local.marks).isEmpty();
        shutdown(yielding);
        shutdown(other);
    }

    @Test
    void givenThreeLogsWithMessagesWhenConsumingShouldTakeTurnsInOrder() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        catalog.addShadow("dc-c");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 3);
        catalog.local.offer(0, 1);
        catalog.shadow("dc-b").offer(10, 11);
        catalog.shadow("dc-c").offer(20, 21);

        List<Long> offsets = new ArrayList<>();
        for (int message = 0; message < 6; message++) {
            offsets.add(offset(next(consumer)));
        }

        assertThat(offsets.subList(0, 3)).containsExactlyInAnyOrder(0L, 10L, 20L);
        assertThat(offsets.subList(3, 6)).containsExactlyInAnyOrder(1L, 11L, 21L);
        shutdown(consumer);
    }

    @Test
    void givenAShadowReaderThatNeverReadsWhenItsTopicIsDeletedShouldStopReadingIt() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.BOTH);
        await(() -> consumer.origins().size() == 2);
        Log idle = catalog.shadow("dc-b");

        // Another topic keeps the shadow stream in the listing.
        catalog.holding.remove(IggyGeoConsumer.shadowStreamName("dc-b", STREAM));

        await(() -> idle.shutdowns.get() == 1);
        assertThat(consumer.origins()).containsExactly(GeoOrigin.local());
        shutdown(consumer);
    }

    @Test
    void givenShadowsOnlyWhenTheLocalTopicIsRenamedShouldReopenTheShadowReaderOnTheNewName() throws Exception {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.localGeo = false;
        catalog.addShadow("dc-b");
        IggyGeoConsumer consumer = started(catalog, GeoSources.SHADOWS_ONLY);
        await(() -> consumer.origins().size() == 1);
        Log oldTopic = catalog.shadow("dc-b");
        // The shadow stream holds both names.
        catalog.otherTopics.add(TOPIC);

        catalog.names = new LogCatalog.TopicNames(STREAM, "refunds");

        await(() -> oldTopic.shutdowns.get() == 1);
        await(() -> catalog.shadow("dc-b") != oldTopic && consumer.origins().contains(DC_B));
        Log newTopic = catalog.shadow("dc-b");
        assertThat(oldTopic.topic).isEqualTo(TOPIC);
        assertThat(newTopic.topic).isEqualTo("refunds");
        newTopic.offer(30);
        assertThat(offset(next(consumer))).isEqualTo(30);
        shutdown(consumer);
    }

    @Test
    void givenANormalLocalTopicWhenBuildingShouldRefuseItBeforeJoiningItsGroup() {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.localGeo = false;

        assertRefusedConfiguration(start(catalog, GeoSources.BOTH));
        assertThat(catalog.localOpens.get()).isZero();
    }

    @Test
    void givenAShadowStreamAsTheStreamOfTheConsumerWhenBuildingShouldRefuseItBeforeJoiningItsGroup() {
        FakeGeoCatalog catalog = new FakeGeoCatalog();
        catalog.localShadowOrigin = Optional.of("dc-b");

        assertRefusedConfiguration(start(catalog, GeoSources.LOCAL_ONLY));
        assertThat(catalog.localOpens.get()).isZero();
    }

    @Test
    void givenOriginsWithAndWithoutANameWhenAskedWhereTheyComeFromShouldBeShadowsExactlyWhenNamed() {
        assertThat(GeoOrigin.local().isLocal()).isTrue();
        assertThat(GeoOrigin.local().name()).isEmpty();
        assertThat(GeoOrigin.local()).hasToString("local");
        assertThat(DC_B.isShadow()).isTrue();
        assertThat(DC_B.name()).contains("dc-b");
        assertThat(DC_B).isEqualTo(GeoOrigin.shadow("dc-b")).isNotEqualTo(DC_C);
    }

    private static void assertInvalidCommand(CompletableFuture<Void> refused) {
        assertThatThrownBy(() -> refused.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .cause()
                .isInstanceOfSatisfying(
                        IggyValidationException.class,
                        error -> assertThat(error.getErrorCode()).isEqualTo(IggyErrorCode.INVALID_COMMAND));
    }

    private static void assertRefusedConfiguration(CompletableFuture<IggyGeoConsumer> started) {
        assertThatThrownBy(() -> started.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOfSatisfying(
                        IggyValidationException.class,
                        refused -> assertThat(refused.getErrorCode()).isEqualTo(IggyErrorCode.INVALID_CONFIGURATION));
    }

    private static CompletableFuture<IggyGeoConsumer> start(FakeGeoCatalog catalog, GeoSources sources) {
        return new IggyGeoConsumer("billing", StreamId.of(STREAM), TopicId.of(TOPIC), sources, DISCOVERY, catalog)
                .start();
    }

    private static IggyGeoConsumer started(FakeGeoCatalog catalog, GeoSources sources) throws Exception {
        return start(catalog, sources).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static GeoReceivedMessage next(IggyGeoConsumer consumer) throws Exception {
        return consumer.next().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static long offset(GeoReceivedMessage received) {
        return received.checkpoint().checkpoint().offset().longValue();
    }

    private static GeoReadException nextError(IggyGeoConsumer consumer) {
        CompletableFuture<GeoReceivedMessage> next = consumer.next();
        assertThatThrownBy(() -> next.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(GeoReadException.class);
        return (GeoReadException) next.handle((message, error) -> error).join();
    }

    private static void shutdown(IggyGeoConsumer consumer) throws Exception {
        consumer.shutdown().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }
}
