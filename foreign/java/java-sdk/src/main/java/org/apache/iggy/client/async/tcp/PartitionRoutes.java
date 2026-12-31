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

import java.math.BigInteger;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.IntToLongFunction;
import java.util.function.Predicate;

final class PartitionRoutes {
    private static final int MAX_ROUTES = 4096;
    private final Map<TargetKey, Group> routes = new LinkedHashMap<>(16, 0.75f, true);
    private final Map<Group, Map<TargetKey, Route>> aliases = new HashMap<>();
    private final Map<TargetKey, TargetKey> countSources = new HashMap<>();

    // A lookup snapshots the sequence before sending. Each alias checks its own refusal, so failures
    // of unrelated partitions never invalidate a confirmation from the primary.
    private volatile long refusals;

    long lookupFence() {
        return refusals;
    }

    Route get(TargetKey key) {
        Group group = routes.get(key);
        return group == null ? null : aliases.get(group).get(key);
    }

    /**
     * The primary of the route of each of {@code count} partitions, the partition at index {@code i} being {@code
     * partitionAt(i)}, or -1 for one without a route that {@code usable} accepts.
     *
     * @param topic the encoded stream and topic identifiers
     */
    int[] primaries(byte[] topic, int count, IntToLongFunction partitionAt, Predicate<Route> usable) {
        // A lookup key only probes the map, which never keeps it, so one array serves every partition.
        byte[] probe = Arrays.copyOf(topic, topic.length + Integer.BYTES);
        int[] primaries = new int[count];
        for (int index = 0; index < count; index++) {
            PollPayloads.writePartition(probe, topic.length, partitionAt.applyAsLong(index));
            Route route = get(TargetKey.of(probe));
            primaries[index] = route != null && usable.test(route) ? route.primaryReplica() : -1;
        }
        return primaries;
    }

    Route countSource(TargetKey topic) {
        TargetKey key = countSources.get(topic);
        return key == null ? null : get(key);
    }

    void clear() {
        countSources.clear();
        routes.clear();
        aliases.clear();
    }

    void invalidateTopic(TargetKey topic) {
        countSources.remove(topic);
        aliases.values()
                .forEach(group -> group.replaceAll((key, route) -> key.startsWith(topic)
                        ? route.markedStale(route.minimumView(), route.refusedAt(), null)
                        : route));
    }

    void markStale(TargetKey key, Route refused, boolean notPrimary, ConnectionInfo hint) {
        long fence = notPrimary ? ++refusals : 0;
        var group = aliases.get(Group.of(key, refused));
        if (group == null) {
            return;
        }
        group.replaceAll((alias, route) -> {
            if (route.comparePosition(refused) > 0) {
                return route;
            }
            if (notPrimary) {
                return route.markedStale(route.view() + 1, fence, hint);
            }
            return route.markedStale(route.minimumView(), route.refusedAt(), hint);
        });
    }

    void put(TargetKey key, Route route, long lookupFence, boolean direct) {
        Group group = Group.of(key, route);
        Group old = routes.get(key);
        validatePosition(key, route, group, lookupFence, direct);
        if (old != null && !old.equals(group)) {
            removeAlias(key, old);
        } else if (old == null && routes.size() >= MAX_ROUTES) {
            var oldest = routes.entrySet().iterator();
            var evicted = oldest.next();
            removeAlias(evicted.getKey(), evicted.getValue());
            countSources.remove(evicted.getKey().topic(), evicted.getKey());
            oldest.remove();
        }
        var members = aliases.computeIfAbsent(group, ignored -> new HashMap<>());
        members.replaceAll((alias, cached) -> route.comparePosition(cached) > 0 || cached.refusedAt() != 0
                ? route.markedStale(route.view(), 0, route.endpoint())
                : cached);
        members.put(key, route);
        routes.put(key, group);
        TargetKey topic = key.topic();
        Route current = countSource(topic);
        if (current == null
                || current.generation() != route.generation()
                || current.context().metadataOp().compareTo(route.context().metadataOp()) <= 0) {
            countSources.put(topic, key);
        }
    }

    private void removeAlias(TargetKey key, Group group) {
        var members = aliases.get(group);
        members.remove(key);
        if (members.isEmpty()) {
            aliases.remove(group);
        }
    }

    private void validatePosition(TargetKey key, Route route, Group group, long lookupFence, boolean direct) {
        Route previous = get(key);
        if (previous != null && previous.generation() == route.generation()) {
            int metadata =
                    route.context().metadataOp().compareTo(previous.context().metadataOp());
            boolean older = group.incarnation().compareTo(previous.context().incarnation()) < 0;
            if (metadata < 0 || (older && (metadata == 0 || !key.usesName()))) {
                throw new IggyServerException(AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED);
            }
        }
        for (Route alias : aliases.getOrDefault(group, Map.of()).values()) {
            if (conflicts(route, alias, lookupFence, direct)) {
                throw new IggyServerException(AsyncTcpConnection.TRANSIENT_NOT_ACCEPTED);
            }
        }
    }

    private static boolean conflicts(Route route, Route alias, long lookupFence, boolean direct) {
        // An attachment binds its partition count and metadata watermark together. A delayed answer
        // cannot replace newer metadata even when the caller uses a different spelling of the key.
        if (route.context().metadataOp().compareTo(alias.context().metadataOp()) < 0) {
            return true;
        }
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
        return !direct || route.epoch().signum() == 0 || lookupFence < alias.refusedAt();
    }

    private record Group(int partition, long generation, BigInteger incarnation) {
        static Group of(TargetKey key, Route route) {
            return new Group(
                    key.partitionId(), route.generation(), route.context().incarnation());
        }
    }
}
