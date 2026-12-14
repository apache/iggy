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
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.cluster.ClusterNode;
import org.apache.iggy.cluster.ClusterNodeRole;
import org.apache.iggy.cluster.ClusterNodeStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Leader selection logic for cluster-aware TCP clients.
 */
final class LeaderAwareness {

    /**
     * How long to wait for a transiently leaderless cluster to elect before
     * proceeding on the current node anyway. A restarted node cedes the
     * primaryship its stale view assigns it, and until the peers' election
     * completes the roster reports no leader; that window is roughly one
     * heartbeat timeout.
     */
    static final Duration LEADERLESS_WAIT_BUDGET = Duration.ofSeconds(5);

    static final Duration LEADERLESS_POLL_INTERVAL = Duration.ofMillis(250);

    private static final Logger log = LoggerFactory.getLogger(LeaderAwareness.class);

    private LeaderAwareness() {}

    /**
     * Finds a healthy leader living elsewhere, polling the roster through a
     * transiently leaderless cluster for up to {@link #LEADERLESS_WAIT_BUDGET}.
     * Resolves to empty when the client should stay on the current node: it
     * already is the leader, the cluster is single-node, no leader appeared
     * within the budget, or the roster could not be fetched. Never resolves
     * exceptionally, so the redirection path cannot fail the login that
     * triggered it.
     */
    static CompletableFuture<LeaderLookup> findLeaderElsewhere(
            Supplier<CompletableFuture<ClusterMetadata>> fetchMetadata, ConnectionInfo currentTarget) {
        return findLeaderElsewhere(fetchMetadata, currentTarget, LEADERLESS_WAIT_BUDGET, LEADERLESS_POLL_INTERVAL);
    }

    static CompletableFuture<LeaderLookup> findLeaderElsewhere(
            Supplier<CompletableFuture<ClusterMetadata>> fetchMetadata,
            ConnectionInfo currentTarget,
            Duration leaderlessWaitBudget,
            Duration leaderlessPollInterval) {
        return findLeaderElsewhere(
                fetchMetadata, currentTarget, leaderlessWaitBudget, leaderlessPollInterval, () -> false);
    }

    static CompletableFuture<LeaderLookup> findLeaderElsewhere(
            Supplier<CompletableFuture<ClusterMetadata>> fetchMetadata,
            ConnectionInfo currentTarget,
            Duration leaderlessWaitBudget,
            Duration leaderlessPollInterval,
            BooleanSupplier clustered) {
        long electionDeadlineNanos = System.nanoTime() + leaderlessWaitBudget.toNanos();
        return pollForLeader(
                fetchMetadata,
                currentTarget,
                leaderlessWaitBudget,
                leaderlessPollInterval,
                electionDeadlineNanos,
                clustered);
    }

    private static CompletableFuture<LeaderLookup> pollForLeader(
            Supplier<CompletableFuture<ClusterMetadata>> fetchMetadata,
            ConnectionInfo currentTarget,
            Duration leaderlessWaitBudget,
            Duration leaderlessPollInterval,
            long electionDeadlineNanos,
            BooleanSupplier clustered) {
        CompletableFuture<ClusterMetadata> fetched;
        try {
            fetched = fetchMetadata.get();
        } catch (RuntimeException fetchError) {
            fetched = CompletableFuture.failedFuture(fetchError);
        }
        return fetched.<CompletableFuture<LeaderLookup>>handleAsync((metadata, error) -> {
                    if (error != null) {
                        log.warn(
                                "Failed to get cluster metadata: {}, connection will continue on server node {}",
                                error.getMessage(),
                                currentTarget.serverAddress());
                        return CompletableFuture.completedFuture(LeaderLookup.inconclusive());
                    }
                    LeaderCheck check;
                    List<ConnectionInfo> endpoints;
                    try {
                        endpoints = nodeTargets(metadata);
                        check = checkLeader(metadata, currentTarget, clustered.getAsBoolean());
                    } catch (RuntimeException selectionError) {
                        log.warn(
                                "Failed to select leader from cluster metadata: {}, connection will continue"
                                        + " on server node {}",
                                selectionError.getMessage(),
                                currentTarget.serverAddress());
                        return CompletableFuture.completedFuture(LeaderLookup.inconclusive());
                    }
                    if (check instanceof LeaderCheck.Redirect redirect) {
                        return CompletableFuture.completedFuture(
                                new LeaderLookup(Optional.of(redirect.target()), endpoints));
                    }
                    if (check instanceof LeaderCheck.NoLeader) {
                        if (System.nanoTime() >= electionDeadlineNanos) {
                            log.warn(
                                    "No active leader found in cluster metadata within {}, connection will"
                                            + " continue on server node {}",
                                    leaderlessWaitBudget,
                                    currentTarget.serverAddress());
                            // A leaderless roster still names where the nodes
                            // are, and that is what a redial needs.
                            return CompletableFuture.completedFuture(new LeaderLookup(Optional.empty(), endpoints));
                        }
                        Executor retryAfterInterval = CompletableFuture.delayedExecutor(
                                leaderlessPollInterval.toMillis(), TimeUnit.MILLISECONDS);
                        return CompletableFuture.supplyAsync(
                                        () -> pollForLeader(
                                                fetchMetadata,
                                                currentTarget,
                                                leaderlessWaitBudget,
                                                leaderlessPollInterval,
                                                electionDeadlineNanos,
                                                clustered),
                                        retryAfterInterval)
                                .thenCompose(Function.identity());
                    }
                    return CompletableFuture.completedFuture(new LeaderLookup(Optional.empty(), endpoints));
                })
                .thenCompose(Function.identity());
    }

    static List<ConnectionInfo> nodeTargets(ClusterMetadata metadata) {
        return nodeTargets(metadata, null);
    }

    /**
     * Every node's target for the tcp transport, in roster order. A node that
     * does not expose the transport reports port 0 and is skipped: dialing it
     * would burn a redial attempt on an endpoint that cannot answer.
     */
    static List<ConnectionInfo> nodeTargets(ClusterMetadata metadata, ConnectionInfo configured) {
        return metadata.nodes().stream()
                .filter(node -> node.endpoints().tcp() != 0)
                .map(node -> nodeTarget(metadata, node, configured))
                .toList();
    }

    static boolean requiresReplicaAddresses(ClusterMetadata metadata, Set<Integer> previous) {
        var nodes = metadata.nodes();
        return nodes.size() > 1
                || (nodes.size() == 1
                        && !previous.isEmpty()
                        && !previous.contains(nodes.get(0).replicaId()));
    }

    /**
     * The endpoint to dial for a node of this roster. A single node advertises
     * its own view of its address, such as a bind address or a container name,
     * and a port map or a port-forward can make that address unreachable. So a
     * one-node roster maps to the configured endpoint. A larger roster keeps the
     * advertised addresses, because partition requests go to specific
     * primaries.
     */
    static ConnectionInfo nodeTarget(ClusterMetadata metadata, ClusterNode node, ConnectionInfo configured) {
        return metadata.nodes().size() == 1 && configured != null
                ? configured
                : new ConnectionInfo(node.ip(), node.endpoints().tcp());
    }

    /**
     * The node that {@code connection} reached, as an address. A name with an
     * address for each node reaches any of them and resolves to every node of
     * the roster, so {@code dialed} stands in only before a channel connects.
     */
    static ConnectionInfo reachedNode(AsyncTcpConnection connection, ConnectionInfo dialed) {
        return Optional.ofNullable(connection)
                .flatMap(AsyncTcpConnection::reachedAddress)
                .filter(address -> address.getAddress() != null)
                .map(LeaderAwareness::target)
                .orElse(dialed);
    }

    private static ConnectionInfo target(InetSocketAddress address) {
        return new ConnectionInfo(address.getAddress().getHostAddress(), address.getPort());
    }

    /**
     * Every roster endpoint after the current one, wrapping once and omitting
     * aliases of the current endpoint. This is the bounded candidate order for
     * a request a partition follower has refused as never admitted.
     */
    static List<ConnectionInfo> rosterWalkTargets(
            List<ConnectionInfo> roster, ConnectionInfo currentTarget, Set<ConnectionInfo> visitedTargets) {
        if (roster.isEmpty()) {
            return List.of();
        }
        int currentIndex = -1;
        for (int index = 0; index < roster.size(); index++) {
            if (isSameAddress(roster.get(index), currentTarget)) {
                currentIndex = index;
                break;
            }
        }
        int start = currentIndex < 0 ? 0 : (currentIndex + 1) % roster.size();
        var targets = new ArrayList<ConnectionInfo>(roster.size());
        for (int offset = 0; offset < roster.size(); offset++) {
            var candidate = roster.get((start + offset) % roster.size());
            if (isSameAddress(candidate, currentTarget)
                    || visitedTargets.stream().anyMatch(visited -> isSameAddress(visited, candidate))
                    || targets.stream().anyMatch(target -> isSameAddress(target, candidate))) {
                continue;
            }
            targets.add(candidate);
        }
        return List.copyOf(targets);
    }

    /**
     * One leader-check verdict from a cluster-metadata snapshot.
     */
    static LeaderCheck checkLeader(ClusterMetadata metadata, ConnectionInfo currentTarget) {
        return checkLeader(metadata, currentTarget, false);
    }

    static LeaderCheck checkLeader(ClusterMetadata metadata, ConnectionInfo currentTarget, boolean clustered) {
        var nodes = metadata.nodes();
        if (!clustered && nodes.size() == 1) {
            log.debug(
                    "Single-node cluster detected ({}), no leader redirection needed",
                    nodes.get(0).name());
            return new LeaderCheck.Stay();
        }

        ClusterNode leader = nodes.stream()
                .filter(node -> node.role() == ClusterNodeRole.Leader && node.status() == ClusterNodeStatus.Healthy)
                .findFirst()
                .orElse(null);
        if (leader == null) {
            log.debug(
                    "No active leader found in cluster metadata for current target {}", currentTarget.serverAddress());
            return new LeaderCheck.NoLeader();
        }

        var leaderTcpPort = leader.endpoints().tcp();
        if (leaderTcpPort == 0) {
            log.warn(
                    "Leader node {} has the tcp transport disabled, connection will continue on server node {}",
                    leader.name(),
                    currentTarget.serverAddress());
            return new LeaderCheck.Stay();
        }

        var leaderTarget = new ConnectionInfo(leader.ip(), leaderTcpPort);
        if (isSameAddress(currentTarget, leaderTarget)) {
            log.debug("Already connected to leader at {}", currentTarget.serverAddress());
            return new LeaderCheck.Stay();
        }

        log.info(
                "Found leader node {} at {}, current connection to {} is not the leader",
                leader.name(),
                leaderTarget.serverAddress(),
                currentTarget.serverAddress());
        return new LeaderCheck.Redirect(leaderTarget);
    }

    /**
     * Whether two targets name the same endpoint. Ports must match; hosts
     * match when they are textually equal after canonicalization or resolve
     * to a common address. Two different loopback addresses do not match,
     * because nodes on one host can share a port on 127.0.0.1, 127.0.0.2 and
     * ::1. Two different addresses of one node, or a hostname the resolver
     * does not know, compare unequal, which at worst costs one redirect hop
     * back to the same node.
     */
    static boolean isSameAddress(ConnectionInfo target1, ConnectionInfo target2) {
        if (isSameSpelling(target1, target2)) {
            return true;
        }
        if (target1.port() != target2.port()) {
            return false;
        }
        return resolveToSameHost(canonicalHost(target1.host()), canonicalHost(target2.host()));
    }

    /**
     * Whether two targets are written the same way, up to canonicalization.
     *
     * The cheap half of {@link #isSameAddress}, for callers that must not
     * block: resolution is a synchronous DNS lookup, and the redial dedup runs
     * on the Netty event loop. Two spellings of one node that only resolution
     * could equate cost one wasted dial per rotation, which is not worth
     * stalling an event loop for.
     */
    static boolean isSameSpelling(ConnectionInfo target1, ConnectionInfo target2) {
        return target1.port() == target2.port() && canonicalHost(target1.host()).equals(canonicalHost(target2.host()));
    }

    private static String canonicalHost(String host) {
        var canonical = host.toLowerCase(Locale.ROOT);
        if (canonical.startsWith("[") && canonical.endsWith("]")) {
            canonical = canonical.substring(1, canonical.length() - 1);
        }
        return canonical;
    }

    private static boolean resolveToSameHost(String host1, String host2) {
        InetAddress[] addresses1;
        InetAddress[] addresses2;
        try {
            addresses1 = InetAddress.getAllByName(host1);
            addresses2 = InetAddress.getAllByName(host2);
        } catch (UnknownHostException resolutionError) {
            log.debug("Could not compare hosts {} and {} by address: {}", host1, host2, resolutionError.getMessage());
            return false;
        }
        List<InetAddress> candidates = Arrays.asList(addresses2);
        return Arrays.stream(addresses1).anyMatch(candidates::contains);
    }

    /**
     * What one leader check learned from the roster: where to go, and every
     * node the cluster named for this transport. A client keeps the latter as
     * redial candidates, because the address it was configured with dies with
     * its node and the roster is unreachable exactly when it is needed.
     */
    record LeaderLookup(Optional<ConnectionInfo> redirect, List<ConnectionInfo> endpoints) {

        LeaderLookup {
            endpoints = List.copyOf(endpoints);
        }

        /** A check that learned nothing: stay put, remember no endpoint. */
        static LeaderLookup inconclusive() {
            return new LeaderLookup(Optional.empty(), List.of());
        }
    }

    /**
     * One leader-check verdict from a cluster-metadata snapshot.
     */
    sealed interface LeaderCheck {

        /** A healthy leader with an enabled tcp transport lives elsewhere; reconnect to it. */
        record Redirect(ConnectionInfo target) implements LeaderCheck {}

        /** Stay on the current node: it is the leader, the cluster is single-node, or the leader is unusable. */
        record Stay() implements LeaderCheck {}

        /** No healthy leader is marked, e.g. mid-election; worth re-polling. */
        record NoLeader() implements LeaderCheck {}
    }
}
