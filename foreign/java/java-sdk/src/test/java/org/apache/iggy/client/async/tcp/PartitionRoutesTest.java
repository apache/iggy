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

import org.apache.iggy.client.ConnectionInfo;
import org.apache.iggy.exception.IggyServerException;
import org.apache.iggy.partition.PartitionContext;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PartitionRoutesTest {
    private static final TargetKey NUMERIC = TargetKey.of(new byte[] {1, 0, 0, 0, 0});
    private static final TargetKey NAME = TargetKey.of(new byte[] {2, 0, 0, 0, 0});

    @Test
    void rejectsConflictingPrimariesAndOldEpochsAcrossAliases() {
        PartitionRoutes routes = new PartitionRoutes();
        var original = route(2, 33, 1);
        routes.put(NUMERIC, original, 0, false);
        assertThatThrownBy(() -> routes.put(NAME, route(2, 33, 2), 0, false)).isInstanceOf(IggyServerException.class);
        routes.markStale(NUMERIC, original, true, original.endpoint());
        routes.invalidateTopic(NUMERIC.topic());
        assertThatThrownBy(() -> routes.put(NAME, original, 0, false)).isInstanceOf(IggyServerException.class);
        var moved = route(3, 0, 2);
        routes.put(NAME, moved, 0, false);
        assertThat(routes.get(NUMERIC).stale()).isTrue();
        assertThatThrownBy(() -> routes.put(NUMERIC, route(2, 100, 1), 0, false))
                .isInstanceOf(IggyServerException.class);
        routes.markStale(NUMERIC, original, true, original.endpoint());
        assertThat(routes.get(NAME).stale()).isFalse();
    }

    @Test
    void reconfirmsOnlyTheMovedTupleReportedDirectlyAfterRefusal() {
        PartitionRoutes routes = new PartitionRoutes();
        var moved = route(1, 2, 3, 21);
        routes.put(NUMERIC, moved, 0, false);
        long earlier = routes.lookupFence();
        routes.markStale(NUMERIC, moved, true, moved.endpoint());
        long current = routes.lookupFence();
        var refreshed = route(1, 2, 3, 24);
        assertThatThrownBy(() -> routes.put(NAME, refreshed, current, false)).isInstanceOf(IggyServerException.class);
        assertThatThrownBy(() -> routes.put(NAME, refreshed, earlier, true)).isInstanceOf(IggyServerException.class);
        assertThatThrownBy(() -> routes.put(NAME, route(1, 2, 3, 20), current, true))
                .isInstanceOf(IggyServerException.class);
        assertThatThrownBy(() -> routes.put(NAME, route(1, 2, 2, 24), current, true))
                .isInstanceOf(IggyServerException.class);
        routes.put(NAME, refreshed, current, true);
        assertThat(routes.get(NAME).stale()).isFalse();
        var staticRoute = route(0, 0, 1);
        routes.clear();
        routes.put(NUMERIC, staticRoute, current, true);
        routes.markStale(NUMERIC, staticRoute, true, staticRoute.endpoint());
        assertThatThrownBy(() -> routes.put(NAME, staticRoute, routes.lookupFence(), true))
                .isInstanceOf(IggyServerException.class);
    }

    @Test
    void acceptsAnOlderHistoryOnlyForRenamedKeysWithNewerMetadata() {
        PartitionRoutes routes = new PartitionRoutes();
        var numeric = TargetKey.of(new byte[] {1, 4, 1, 0, 0, 0, 1, 4, 2, 0, 0, 0, 0, 0, 0, 0});
        var namedTopic = TargetKey.of(new byte[] {1, 4, 1, 0, 0, 0, 2, 1, 'a', 0, 0, 0, 0});
        var namedStream = TargetKey.of(new byte[] {2, 1, 's', 1, 4, 2, 0, 0, 0, 0, 0, 0, 0});
        for (var key : new TargetKey[] {numeric, namedTopic, namedStream}) {
            routes.put(key, route(2, 9, 1, 21, 7), 0, false);
            assertThatThrownBy(() -> routes.put(key, route(0, 1, 2, 21, 4), 0, false))
                    .isInstanceOf(IggyServerException.class);
        }
        var renamed = route(0, 1, 2, 22, 4);
        assertThatThrownBy(() -> routes.put(numeric, renamed, 0, false)).isInstanceOf(IggyServerException.class);
        routes.put(namedTopic, renamed, 0, false);
        routes.put(namedStream, renamed, 0, false);
        assertThat(routes.get(namedStream)).isEqualTo(renamed);
        assertThat(routes.get(namedTopic)).isEqualTo(renamed);
        assertThat(routes.get(numeric).context().incarnation()).isEqualTo(BigInteger.valueOf(7));
    }

    @Test
    void keepsTheMetadataWatermarkAcrossAliasesAndAcceptsANewerPositionAfterRefusal() {
        PartitionRoutes routes = new PartitionRoutes();
        var moved = route(2, 0xffff_ffffL, 1, 21);
        routes.put(NUMERIC, moved, 0, false);
        routes.markStale(NUMERIC, moved, true, moved.endpoint());
        assertThatThrownBy(() -> routes.put(NAME, moved, 0, true)).isInstanceOf(IggyServerException.class);
        assertThatThrownBy(() -> routes.put(NAME, route(3, 0, 2, 20), 0, true)).isInstanceOf(IggyServerException.class);
        var latest = route(3, 0, 2, 22);
        routes.put(NAME, latest, 0, false);
        assertThat(routes.get(NAME)).isEqualTo(latest);
        routes.invalidateTopic(NUMERIC.topic());
        assertThat(routes.countSource(NUMERIC.topic())).isNull();
        assertThat(routes.get(NUMERIC).hint()).isNull();
    }

    @Test
    void forgetsAliasFloorsOnEvictionAndClear() {
        PartitionRoutes routes = new PartitionRoutes();
        routes.put(NAME, route(2, 33, 1), 0, false);
        for (int id = 1; id <= 4096; id++) {
            var key = TargetKey.of(new byte[] {1, (byte) id, (byte) (id >>> 8), 0, 0});
            routes.put(key, route(2, 33, 1), 0, false);
        }
        assertThat(routes.get(NAME)).isNull();
        routes.put(NUMERIC, route(1, 0, 2), 0, false);
        routes.clear();
        routes.put(NAME, route(1, 0, 1), 0, false);
        assertThat(routes.get(NAME).primaryReplica()).isEqualTo(1);
    }

    static PollRouter.Route route(long epoch, long view, int primary) {
        return route(epoch, view, primary, 10);
    }

    private static PollRouter.Route route(long epoch, long view, int primary, long metadataOp) {
        return route(epoch, view, primary, metadataOp, 1);
    }

    private static PollRouter.Route route(long epoch, long view, int primary, long metadataOp, long incarnation) {
        return new PollRouter.Route(
                new ConnectionInfo("127.0.0.1", 8090 + primary),
                null,
                null,
                1,
                new byte[32],
                new PartitionContext(BigInteger.valueOf(incarnation), BigInteger.ZERO, BigInteger.valueOf(metadataOp)),
                1,
                false,
                primary,
                BigInteger.valueOf(epoch),
                view,
                view,
                0,
                false,
                null,
                0L,
                new RouteConfirmation(0));
    }
}
