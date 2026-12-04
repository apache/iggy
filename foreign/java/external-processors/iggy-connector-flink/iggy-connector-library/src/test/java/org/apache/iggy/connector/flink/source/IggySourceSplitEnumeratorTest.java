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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

class IggySourceSplitEnumeratorTest {

    private static final String GROUP = "billing";

    private final FakeIggy iggy = new FakeIggy();
    private final FakeEnumeratorContext context = new FakeEnumeratorContext();

    @BeforeEach
    void createTopicAndGroup() {
        iggy.createTopic("orders", "payments", 2);
        iggy.createGroup("orders", "payments", GROUP);
    }

    @Test
    void discoveredSplitsStartAtTheGroupOffset() {
        context.registerReader(0);
        IggySourceSplitEnumerator enumerator = enumerator(null);

        enumerator.start();
        context.runCalls();

        assertThat(context.assignedTo(0))
                .containsExactly(
                        IggySourceSplit.fromGroupOffset("orders", "payments", 0),
                        IggySourceSplit.fromGroupOffset("orders", "payments", 1));
    }

    @Test
    void aTopicWithoutTheGroupWaitsUntilTheGroupExists() {
        FakeIggy withoutGroup = new FakeIggy();
        withoutGroup.createTopic("orders", "payments", 1);
        context.registerReader(0);
        IggySourceSplitEnumerator enumerator =
                new IggySourceSplitEnumerator(context, withoutGroup.client(), "orders", "payments", GROUP, null);
        enumerator.start();
        context.runCalls();
        assertThat(context.assigned()).isEmpty();

        withoutGroup.createGroup("orders", "payments", GROUP);
        context.runCalls();

        assertThat(context.assignedTo(0)).containsExactly(IggySourceSplit.fromGroupOffset("orders", "payments", 0));
    }

    @Test
    void eachSplitWaitsForItsOwnerRatherThanGoingToTheFirstReader() {
        FakeEnumeratorContext twoReaders = new FakeEnumeratorContext(2);
        IggySourceSplitEnumerator enumerator =
                new IggySourceSplitEnumerator(twoReaders, iggy.client(), "orders", "payments", GROUP, null);
        enumerator.start();
        twoReaders.runCalls();
        assertThat(twoReaders.assigned()).isEmpty();

        twoReaders.registerReader(1);
        enumerator.addReader(1);
        assertThat(twoReaders.assignedTo(1)).hasSize(1);
        assertThat(twoReaders.assignedTo(0)).isEmpty();

        twoReaders.registerReader(0);
        enumerator.addReader(0);
        assertThat(twoReaders.assignedTo(0)).hasSize(1);
        assertThat(twoReaders.assignedTo(0)).doesNotContainAnyElementsOf(twoReaders.assignedTo(1));
    }

    @Test
    void thePartitionsOfATopicAreSpreadEvenlyOverTheReaders() {
        Map<Integer, Integer> splitsPerReader = new TreeMap<>();
        for (int partition = 0; partition < 6; partition++) {
            splitsPerReader.merge(
                    IggySourceSplitEnumerator.owner(
                            IggySourceSplit.fromGroupOffset("orders", "payments", partition), 3),
                    1,
                    Integer::sum);
        }

        assertThat(splitsPerReader).containsExactly(Map.entry(0, 2), Map.entry(1, 2), Map.entry(2, 2));
    }

    @Test
    void splitsAddedBackAreAssignedAgainWithTheirOffsets() throws Exception {
        context.registerReader(0);
        IggySourceSplitEnumerator enumerator = enumerator(null);
        enumerator.start();
        context.runCalls();
        context.unregisterReader(0);

        IggySourceSplit returned = IggySourceSplit.atOffset("orders", "payments", 1, 7L);
        enumerator.addSplitsBack(List.of(returned), 0);
        assertThat(enumerator.snapshotState(1L).getPendingSplits()).containsExactly(returned);

        context.registerReader(0);
        enumerator.addReader(0);

        assertThat(context.assignedTo(0)).endsWith(returned);
        assertThat(enumerator.snapshotState(2L).getPendingSplits()).isEmpty();
    }

    @Test
    void restoredEnumeratorDoesNotAssignTheReadersSplitsAgain() throws Exception {
        context.registerReader(0);
        IggySourceSplitEnumerator first = enumerator(null);
        first.start();
        context.runCalls();
        IggySourceEnumeratorState state = first.snapshotState(1L);

        FakeEnumeratorContext restoredContext = new FakeEnumeratorContext();
        restoredContext.registerReader(0);
        IggySourceSplitEnumerator restored = new IggySourceSplitEnumerator(
                restoredContext, iggy.client(), "orders", "payments", GROUP, throughCheckpoint(state));
        restored.start();
        restoredContext.runCalls();
        restored.addReader(0);

        assertThat(restoredContext.assigned()).isEmpty();
    }

    private IggySourceSplitEnumerator enumerator(IggySourceEnumeratorState state) {
        return new IggySourceSplitEnumerator(context, iggy.client(), "orders", "payments", GROUP, state);
    }

    private static IggySourceEnumeratorState throughCheckpoint(IggySourceEnumeratorState state) throws Exception {
        IggySourceEnumeratorStateSerializer serializer = new IggySourceEnumeratorStateSerializer();
        return serializer.deserialize(serializer.getVersion(), serializer.serialize(state));
    }
}
