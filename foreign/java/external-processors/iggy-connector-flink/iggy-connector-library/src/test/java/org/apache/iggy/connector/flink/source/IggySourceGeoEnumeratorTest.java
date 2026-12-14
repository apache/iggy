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

import org.apache.iggy.client.async.reader.GeoSources;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.topic.TopicType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IggySourceGeoEnumeratorTest {

    private static final String GROUP = "billing";

    private final FakeIggy iggy = new FakeIggy();
    private final FakeEnumeratorContext context = new FakeEnumeratorContext();

    @BeforeEach
    void createGroup() {
        iggy.createGroup("orders", "payments", GROUP);
    }

    @Test
    void findsTheLocalTopicAndEachShadowWithItsGroup() {
        iggy.createGeoTopic("orders", "payments", 2);
        String dcB = shadowWithGroup("dc-b", 1);
        String otherStreamShadow = iggy.createShadow("dc-c", "sales", "payments", 1);
        iggy.createGroup(otherStreamShadow, "payments", GROUP);
        context.registerReader(0);

        start(GeoSources.BOTH, null);

        assertThat(context.assignedTo(0))
                .containsExactly(
                        IggySourceSplit.fromGroupOffset("orders", "payments", 0),
                        IggySourceSplit.fromGroupOffset("orders", "payments", 1),
                        IggySourceSplit.fromGroupOffset(dcB, "payments", 0).withOrigin("dc-b"));
        assertThat(context.periods()).containsExactly(5_000L);
    }

    @Test
    void sourcesChooseTheTopics() {
        iggy.createGeoTopic("orders", "payments", 1);
        String dcB = shadowWithGroup("dc-b", 1);
        context.registerReader(0);

        start(GeoSources.SHADOWS_ONLY, null);

        assertThat(context.assignedTo(0))
                .containsExactly(
                        IggySourceSplit.fromGroupOffset(dcB, "payments", 0).withOrigin("dc-b"));

        FakeEnumeratorContext localContext = new FakeEnumeratorContext();
        localContext.registerReader(0);
        IggySourceSplitEnumerator local = enumerator(localContext, GeoSources.LOCAL_ONLY, null);
        local.start();
        localContext.runCalls();

        assertThat(localContext.assignedTo(0))
                .containsExactly(IggySourceSplit.fromGroupOffset("orders", "payments", 0));
    }

    @Test
    void rediscoveryAddsANewShadowAndNewPartitions() {
        iggy.createGeoTopic("orders", "payments", 1);
        context.registerReader(0);
        IggySourceSplitEnumerator enumerator = start(GeoSources.BOTH, null);
        assertThat(context.assignedTo(0)).hasSize(1);

        String dcB = shadowWithGroup("dc-b", 1);
        iggy.createGeoTopic("orders", "payments", 2);
        context.runCalls();

        assertThat(context.assignedTo(0))
                .containsExactly(
                        IggySourceSplit.fromGroupOffset("orders", "payments", 0),
                        IggySourceSplit.fromGroupOffset("orders", "payments", 1),
                        IggySourceSplit.fromGroupOffset(dcB, "payments", 0).withOrigin("dc-b"));
        assertThat(enumerator.snapshotState(1L).getRetiredSplitIds()).isEmpty();
    }

    @Test
    void aShadowWithoutTheGroupWaitsUntilTheGroupExists() {
        iggy.createGeoTopic("orders", "payments", 1);
        String dcB = iggy.createShadow("dc-b", "orders", "payments", 1);
        context.registerReader(0);
        start(GeoSources.BOTH, null);
        assertThat(context.assignedTo(0))
                .extracting(IggySourceSplit::getStreamId)
                .containsExactly("orders");

        iggy.createGroup(dcB, "payments", GROUP);
        context.runCalls();

        assertThat(context.assignedTo(0))
                .extracting(IggySourceSplit::getStreamId)
                .containsExactly("orders", dcB);
    }

    @Test
    void aShadowThatIsGoneIsRetiredAndTheReadersAreTold() {
        iggy.createGeoTopic("orders", "payments", 1);
        String dcB = shadowWithGroup("dc-b", 2);
        FakeEnumeratorContext twoReaders = new FakeEnumeratorContext(2);
        twoReaders.registerReader(0);
        twoReaders.registerReader(1);
        IggySourceSplitEnumerator enumerator = enumerator(twoReaders, GeoSources.BOTH, null);
        enumerator.start();
        twoReaders.runCalls();

        iggy.deleteStream(dcB);
        twoReaders.runCalls();

        Set<String> retired = Set.of(dcB + "-payments-0", dcB + "-payments-1");
        assertThat(twoReaders.eventsTo(0)).containsExactly(new IggySplitsRetiredEvent(retired));
        assertThat(twoReaders.eventsTo(1)).containsExactly(new IggySplitsRetiredEvent(retired));
        IggySourceEnumeratorState state = enumerator.snapshotState(1L);
        assertThat(state.getRetiredSplitIds()).isEqualTo(retired);
        assertThat(state.getAssignedSplits())
                .extracting(IggySourceSplit::getStreamId)
                .containsOnly("orders");

        twoReaders.runCalls();
        assertThat(twoReaders.eventsTo(0)).hasSize(1);
    }

    @Test
    void aReaderThatRegistersLaterHearsOfTheRetiredSplits() throws Exception {
        iggy.createGeoTopic("orders", "payments", 1);
        String dcB = shadowWithGroup("dc-b", 1);
        context.registerReader(0);
        IggySourceSplitEnumerator enumerator = start(GeoSources.BOTH, null);
        iggy.deleteStream(dcB);
        context.runCalls();

        FakeEnumeratorContext restoredContext = new FakeEnumeratorContext();
        IggySourceSplitEnumerator restored =
                enumerator(restoredContext, GeoSources.BOTH, throughCheckpoint(enumerator.snapshotState(1L)));
        restored.start();
        restoredContext.runCalls();
        IggySourceSplit local = IggySourceSplit.atOffset("orders", "payments", 0, 3L);
        restoredContext.registerReader(
                0,
                List.of(local, IggySourceSplit.atOffset(dcB, "payments", 0, 2L).withOrigin("dc-b")));
        restored.addReader(0);

        assertThat(restoredContext.eventsTo(0))
                .containsExactly(new IggySplitsRetiredEvent(Set.of(dcB + "-payments-0")));
        assertThat(restoredContext.assignedTo(0)).containsExactly(local);
    }

    @Test
    void aShadowThatComesBackIsReadAgain() {
        iggy.createGeoTopic("orders", "payments", 1);
        String dcB = shadowWithGroup("dc-b", 1);
        context.registerReader(0);
        IggySourceSplitEnumerator enumerator = start(GeoSources.BOTH, null);
        iggy.deleteStream(dcB);
        context.runCalls();

        shadowWithGroup("dc-b", 1);
        context.runCalls();

        assertThat(context.assignedTo(0))
                .filteredOn(split -> split.getStreamId().equals(dcB))
                .hasSize(2);
        assertThat(enumerator.snapshotState(1L).getRetiredSplitIds()).isEmpty();
    }

    @Test
    void aFailedListingRetiresNothing() {
        iggy.createGeoTopic("orders", "payments", 1);
        shadowWithGroup("dc-b", 1);
        context.registerReader(0);
        IggySourceSplitEnumerator enumerator = start(GeoSources.BOTH, null);

        iggy.failListing(FakeIggy.serverError(IggyErrorCode.UNAUTHORIZED));
        context.runCalls();
        context.runCalls();

        assertThat(context.eventsTo(0)).isEmpty();
        assertThat(enumerator.snapshotState(1L).getAssignedSplits()).hasSize(2);
    }

    @Test
    void refusesALocalTopicThatIsNotAGeoTopic() {
        iggy.createTopic("orders", "payments", 1);
        IggySourceSplitEnumerator enumerator = enumerator(context, GeoSources.BOTH, null);
        enumerator.start();

        assertThatThrownBy(context::runCalls)
                .isInstanceOf(IllegalStateException.class)
                .cause()
                .isInstanceOf(IggyValidationException.class)
                .hasMessageContaining("not a geo topic");
    }

    @Test
    void refusesALocalStreamThatIsAShadowStream() {
        iggy.createTopicIn("orders", "dc-b", "payments", TopicType.GEO, 1);
        IggySourceSplitEnumerator enumerator = enumerator(context, GeoSources.BOTH, null);
        enumerator.start();

        assertThatThrownBy(context::runCalls)
                .isInstanceOf(IllegalStateException.class)
                .cause()
                .isInstanceOf(IggyValidationException.class)
                .hasMessageContaining("is a shadow stream");
    }

    @Test
    void withoutShadowsTheEnumeratorFindsThePartitionsOnceAndListsNoStreams() {
        iggy.createTopic("orders", "payments", 1);
        iggy.failListing(new IllegalStateException("A source without shadows lists no streams"));
        context.registerReader(0);
        IggySourceSplitEnumerator enumerator =
                new IggySourceSplitEnumerator(context, iggy.client(), "orders", "payments", GROUP, null);

        enumerator.start();
        context.runCalls();
        iggy.createTopic("orders", "payments", 2);
        context.runCalls();

        assertThat(context.periods()).containsExactly(5_000L);
        assertThat(context.assignedTo(0)).containsExactly(IggySourceSplit.fromGroupOffset("orders", "payments", 0));
    }

    @Test
    void theLocalTopicWithoutTheGroupWaitsUntilTheGroupExists() {
        FakeIggy withoutGroup = new FakeIggy();
        withoutGroup.createGeoTopic("orders", "payments", 1);
        String dcB = withoutGroup.createShadow("dc-b", "orders", "payments", 1);
        withoutGroup.createGroup(dcB, "payments", GROUP);
        context.registerReader(0);
        IggySourceSplitEnumerator enumerator = new IggySourceSplitEnumerator(
                context,
                withoutGroup.client(),
                "orders",
                "payments",
                GROUP,
                GeoSources.BOTH,
                Duration.ofSeconds(5),
                null);
        enumerator.start();
        context.runCalls();
        assertThat(context.assignedTo(0))
                .extracting(IggySourceSplit::getStreamId)
                .containsExactly(dcB);

        withoutGroup.createGroup("orders", "payments", GROUP);
        context.runCalls();

        assertThat(context.assignedTo(0))
                .extracting(IggySourceSplit::getStreamId)
                .containsExactly(dcB, "orders");
        assertThat(enumerator.snapshotState(1L).getRetiredSplitIds()).isEmpty();
    }

    private String shadowWithGroup(String origin, int partitions) {
        String shadowStream = iggy.createShadow(origin, "orders", "payments", partitions);
        iggy.createGroup(shadowStream, "payments", GROUP);
        return shadowStream;
    }

    private IggySourceSplitEnumerator start(GeoSources sources, IggySourceEnumeratorState state) {
        IggySourceSplitEnumerator enumerator = enumerator(context, sources, state);
        enumerator.start();
        context.runCalls();
        return enumerator;
    }

    private IggySourceSplitEnumerator enumerator(
            FakeEnumeratorContext enumeratorContext, GeoSources sources, IggySourceEnumeratorState state) {
        return new IggySourceSplitEnumerator(
                enumeratorContext, iggy.client(), "orders", "payments", GROUP, sources, Duration.ofSeconds(5), state);
    }

    private static IggySourceEnumeratorState throughCheckpoint(IggySourceEnumeratorState state) throws Exception {
        IggySourceEnumeratorStateSerializer serializer = new IggySourceEnumeratorStateSerializer();
        return serializer.deserialize(serializer.getVersion(), serializer.serialize(state));
    }
}
