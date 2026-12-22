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

import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.reader.FakeTransport.TIMEOUT;
import static org.assertj.core.api.Assertions.assertThat;

class ReaderSupportTest {
    private final FakeTransport transport = new FakeTransport(false);
    private final OffsetTracker tracker = new OffsetTracker();
    private final ReaderTransport trackedTransport = tracker.track(transport);

    /** A lower offset on the server can come from another session, so nothing is written and the value stays. */
    @Test
    void shouldWriteNothingAndKeepTheTrackedOffsetWhenTheServerHoldsAnOffsetBelowThePoint() throws Exception {
        trackedTransport
                .store(1L, BigInteger.valueOf(7), FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        transport.offsets.put(1L, 3L);
        transport.sent.clear();

        ReaderSupport.storeBeforeIfStored(trackedTransport, tracker, 1L, BigInteger.TEN, FakeTransport.CONTEXT)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        assertThat(transport.lookups).containsExactly(1L);
        assertThat(transport.sent).isEmpty();
        assertThat(transport.deleted).isEmpty();
        assertThat(transport.offsets).containsEntry(1L, 3L);
        assertThat(tracker.lastStoredOffset(1L)).contains(BigInteger.valueOf(7));
    }
}
