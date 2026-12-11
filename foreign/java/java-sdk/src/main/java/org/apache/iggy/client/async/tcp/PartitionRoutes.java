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
import org.apache.iggy.client.async.tcp.PollRouter.Route;
import org.apache.iggy.exception.IggyServerException;

import java.util.LinkedHashMap;
import java.util.Map;

final class PartitionRoutes {
    private static final int MAX_ROUTES = 4096;
    private final Map<TargetKey, Route> routes = new LinkedHashMap<>(16, 0.75f, true);

    private volatile long refusals;

    long lookupFence() {
        return refusals;
    }

    Route get(TargetKey key) {
        return routes.get(key);
    }

    void clear() {
        routes.clear();
    }

    void invalidateTopic(TargetKey topic) {
        routes.replaceAll((key, route) -> key.startsWith(topic)
                ? route.markedStale(route.minimumView(), route.refusedAt(), route.hint())
                : route);
    }

    void markStale(TargetKey key, Route refused, boolean notPrimary, ConnectionInfo hint) {
        long fence = notPrimary ? ++refusals : 0;
        routes.replaceAll((alias, route) -> {
            if (!sameGroup(key, refused, alias, route) || route.comparePosition(refused) > 0) {
                return route;
            }
            if (notPrimary) {
                return route.markedStale(route.view() + 1, fence, hint);
            }
            return route.markedStale(route.minimumView(), route.refusedAt(), hint);
        });
    }

    void put(TargetKey key, Route route, Map<TargetKey, Long> counts, long lookupFence, boolean direct) {
        validatePosition(key, route, lookupFence, direct);
        routes.replaceAll((alias, cached) ->
                sameGroup(key, route, alias, cached) && (route.comparePosition(cached) > 0 || cached.refusedAt() != 0)
                        ? route.markedStale(route.view(), 0, route.endpoint())
                        : cached);
        if (routes.size() >= MAX_ROUTES && !routes.containsKey(key)) {
            var oldest = routes.keySet().iterator();
            TargetKey evicted = oldest.next();
            oldest.remove();
            counts.remove(evicted.topic());
        }
        routes.put(key, route);
    }

    private static boolean sameGroup(TargetKey key, Route route, TargetKey alias, Route other) {
        return key.samePartition(alias)
                && other.generation() == route.generation()
                && other.context().incarnation().equals(route.context().incarnation());
    }

    private void validatePosition(TargetKey key, Route route, long lookupFence, boolean direct) {
        Route previous = routes.get(key);
        if (previous != null
                && previous.generation() == route.generation()
                && (previous.context().incarnation().compareTo(route.context().incarnation()) > 0
                        || previous.context()
                                        .metadataOp()
                                        .compareTo(route.context().metadataOp())
                                > 0)) {
            throw new IggyServerException(AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED);
        }
        for (var entry : routes.entrySet()) {
            Route alias = entry.getValue();
            if (sameGroup(key, route, entry.getKey(), alias) && conflicts(route, alias, lookupFence, direct)) {
                throw new IggyServerException(AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED);
            }
        }
    }

    private static boolean conflicts(Route route, Route alias, long lookupFence, boolean direct) {
        int position = route.comparePosition(alias);
        if (position != 0) {
            return position < 0;
        }
        if (route.primaryReplica() != alias.primaryReplica()) {
            return true;
        }
        if (route.view() >= alias.minimumView()) {
            return false;
        }
        return !direct
                || route.epoch().signum() == 0
                || lookupFence < alias.refusedAt()
                || route.context().metadataOp().compareTo(alias.context().metadataOp()) < 0;
    }
}
