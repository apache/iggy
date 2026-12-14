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
import org.apache.iggy.client.async.tcp.LeaderAwareness.LeaderCheck;
import org.apache.iggy.cluster.ClusterMetadata;
import org.apache.iggy.cluster.ClusterNode;
import org.apache.iggy.cluster.ClusterNodeRole;
import org.apache.iggy.cluster.ClusterNodeStatus;
import org.apache.iggy.cluster.TransportEndpoints;
import org.apache.iggy.exception.IggyConnectionException;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

class LeaderAwarenessTest {

    private static ClusterNode node(
            String name, String ip, int tcpPort, ClusterNodeRole role, ClusterNodeStatus status) {
        return new ClusterNode(0, name, ip, new TransportEndpoints(tcpPort, 8080, 3000, 8070), role, status);
    }

    private static ClusterMetadata cluster(ClusterNode... nodes) {
        return new ClusterMetadata("test-cluster", List.of(nodes));
    }

    private static ClusterMetadata leaderlessCluster() {
        return cluster(
                node("node-0", "iggy-0", 8091, ClusterNodeRole.Follower, ClusterNodeStatus.Healthy),
                node("node-1", "iggy-1", 8092, ClusterNodeRole.Follower, ClusterNodeStatus.Healthy));
    }

    private static ClusterMetadata clusterWithLeaderElsewhere() {
        return cluster(
                node("leader-node", "iggy-leader", 8091, ClusterNodeRole.Leader, ClusterNodeStatus.Healthy),
                node("follower-node", "iggy-follower", 8092, ClusterNodeRole.Follower, ClusterNodeStatus.Healthy));
    }

    @Test
    void shouldUseAdvertisedAddressesOnceTheSeedLeaves() {
        var single = cluster(node("survivor", "iggy-0", 8090, ClusterNodeRole.Leader, ClusterNodeStatus.Healthy));
        assertThat(LeaderAwareness.requiresReplicaAddresses(single, Set.of())).isFalse();
        assertThat(LeaderAwareness.requiresReplicaAddresses(single, Set.of(0))).isFalse();
        assertThat(LeaderAwareness.requiresReplicaAddresses(single, Set.of(1))).isTrue();
        assertThat(LeaderAwareness.requiresReplicaAddresses(clusterWithLeaderElsewhere(), Set.of()))
                .isTrue();
    }

    @Nested
    class ReachedNode {

        @Test
        void shouldNameTheNodeByTheAddressItsChannelReachedAfterTheChannelCloses() throws Exception {
            InetAddress loopback = InetAddress.getLoopbackAddress();
            try (ServerSocket node = new ServerSocket(0, 4, loopback)) {
                var dialed = new ConnectionInfo("localhost", node.getLocalPort());
                var reached = new ConnectionInfo(loopback.getHostAddress(), node.getLocalPort());
                var connection = new AsyncTcpConnection(
                        dialed.host(),
                        dialed.port(),
                        false,
                        Optional.empty(),
                        new AsyncTcpConnection.TcpConnectionPoolConfig(1000, 50),
                        Optional.empty(),
                        1,
                        Optional.of(Duration.ofSeconds(1)),
                        Optional.of(Duration.ofSeconds(2)),
                        Duration.ofHours(1),
                        1024 * 1024,
                        null,
                        errorCode -> {},
                        (source, cause) -> {});
                try {
                    assertThat(LeaderAwareness.reachedNode(null, dialed)).isEqualTo(dialed);
                    assertThat(LeaderAwareness.reachedNode(connection, dialed)).isEqualTo(dialed);

                    connection.connect().get(5, TimeUnit.SECONDS);
                    node.accept().close();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (connection.hasOpenChannel() && System.nanoTime() < deadline) {
                        Thread.sleep(10);
                    }

                    assertThat(connection.hasOpenChannel()).isFalse();
                    assertThat(LeaderAwareness.reachedNode(connection, dialed)).isEqualTo(reached);
                } finally {
                    connection.close().get(5, TimeUnit.SECONDS);
                }
            }
        }

        @Test
        void shouldRedirectFromTheFollowerThatANameOfEveryNodeReached() {
            var reachedFollower = new ConnectionInfo("10.0.0.2", 8090);
            var metadata = cluster(
                    node("node-0", "10.0.0.1", 8090, ClusterNodeRole.Leader, ClusterNodeStatus.Healthy),
                    node("node-1", "10.0.0.2", 8090, ClusterNodeRole.Follower, ClusterNodeStatus.Healthy),
                    node("node-2", "10.0.0.3", 8090, ClusterNodeRole.Follower, ClusterNodeStatus.Healthy));

            assertThat(LeaderAwareness.checkLeader(metadata, reachedFollower))
                    .isEqualTo(new LeaderCheck.Redirect(new ConnectionInfo("10.0.0.1", 8090)));
        }
    }

    @Nested
    class CheckLeader {

        @Test
        void shouldFollowTheOnlyRemainingLeaderAfterShrink() {
            var metadata =
                    cluster(node("survivor", "127.0.0.2", 8090, ClusterNodeRole.Leader, ClusterNodeStatus.Healthy));
            assertThat(LeaderAwareness.checkLeader(metadata, new ConnectionInfo("127.0.0.1", 8090), true))
                    .isEqualTo(new LeaderCheck.Redirect(new ConnectionInfo("127.0.0.2", 8090)));
        }

        @Test
        void shouldStayForSingleNodeCluster() {
            var metadata =
                    cluster(node("iggy-node", "other-host", 8090, ClusterNodeRole.Leader, ClusterNodeStatus.Healthy));

            var check = LeaderAwareness.checkLeader(metadata, new ConnectionInfo("localhost", 8090));

            assertThat(check).isInstanceOf(LeaderCheck.Stay.class);
        }

        @Test
        void shouldRedirectToHealthyLeaderOnAnotherNode() {
            var check = LeaderAwareness.checkLeader(
                    clusterWithLeaderElsewhere(), new ConnectionInfo("iggy-follower", 8092));

            assertThat(check).isEqualTo(new LeaderCheck.Redirect(new ConnectionInfo("iggy-leader", 8091)));
        }

        @Test
        void shouldStayWhenAlreadyOnLeader() {
            var check =
                    LeaderAwareness.checkLeader(clusterWithLeaderElsewhere(), new ConnectionInfo("iggy-leader", 8091));

            assertThat(check).isInstanceOf(LeaderCheck.Stay.class);
        }

        @Test
        void shouldReportLeaderlessClusterAsNoLeader() {
            var check = LeaderAwareness.checkLeader(leaderlessCluster(), new ConnectionInfo("iggy-1", 8092));

            assertThat(check).isInstanceOf(LeaderCheck.NoLeader.class);
        }

        @Test
        void shouldReportUnhealthyLeaderAsNoLeader() {
            var metadata = cluster(
                    node("leader-node", "iggy-leader", 8091, ClusterNodeRole.Leader, ClusterNodeStatus.Unreachable),
                    node("follower-node", "iggy-follower", 8092, ClusterNodeRole.Follower, ClusterNodeStatus.Healthy));

            var check = LeaderAwareness.checkLeader(metadata, new ConnectionInfo("iggy-follower", 8092));

            assertThat(check).isInstanceOf(LeaderCheck.NoLeader.class);
        }

        @Test
        void shouldStayWhenLeaderTcpTransportIsDisabled() {
            var metadata = cluster(
                    node("leader-node", "iggy-leader", 0, ClusterNodeRole.Leader, ClusterNodeStatus.Healthy),
                    node("follower-node", "iggy-follower", 8092, ClusterNodeRole.Follower, ClusterNodeStatus.Healthy));

            var check = LeaderAwareness.checkLeader(metadata, new ConnectionInfo("iggy-follower", 8092));

            assertThat(check).isInstanceOf(LeaderCheck.Stay.class);
        }

        @Test
        void shouldTreatLocalhostAndLoopbackAsSameAddress() {
            var metadata = cluster(
                    node("leader-node", "127.0.0.1", 8091, ClusterNodeRole.Leader, ClusterNodeStatus.Healthy),
                    node("follower-node", "127.0.0.1", 8092, ClusterNodeRole.Follower, ClusterNodeStatus.Healthy));

            var check = LeaderAwareness.checkLeader(metadata, new ConnectionInfo("localhost", 8091));

            assertThat(check).isInstanceOf(LeaderCheck.Stay.class);
        }

        @Test
        void shouldRedirectFromALoopbackFollowerToALoopbackLeaderOnTheSamePort() {
            var metadata = cluster(
                    node("leader-node", "127.0.0.1", 8090, ClusterNodeRole.Leader, ClusterNodeStatus.Healthy),
                    node("follower-node", "127.0.0.2", 8090, ClusterNodeRole.Follower, ClusterNodeStatus.Healthy));

            var check = LeaderAwareness.checkLeader(metadata, new ConnectionInfo("127.0.0.2", 8090));

            assertThat(check).isEqualTo(new LeaderCheck.Redirect(new ConnectionInfo("127.0.0.1", 8090)));
        }

        @Test
        void shouldReportEmptyRosterAsNoLeader() {
            var check = LeaderAwareness.checkLeader(cluster(), new ConnectionInfo("localhost", 8090));

            assertThat(check).isInstanceOf(LeaderCheck.NoLeader.class);
        }
    }

    @Nested
    class AddressComparison {

        private boolean isSameAddress(String host1, int port1, String host2, int port2) {
            return LeaderAwareness.isSameAddress(new ConnectionInfo(host1, port1), new ConnectionInfo(host2, port2));
        }

        @Test
        void shouldMatchIdenticalAddresses() {
            assertThat(isSameAddress("127.0.0.1", 8090, "127.0.0.1", 8090)).isTrue();
        }

        @Test
        void shouldWalkEveryOtherRosterEndpointOnce() {
            var first = new ConnectionInfo("iggy-0", 8090);
            var second = new ConnectionInfo("iggy-1", 8091);
            var third = new ConnectionInfo("iggy-2", 8092);

            assertThat(LeaderAwareness.rosterWalkTargets(List.of(first, second, third), second, Set.of(second)))
                    .containsExactly(third, first);
        }

        @Test
        void shouldOmitAliasesOfTheCurrentEndpointFromRosterWalk() {
            var current = new ConnectionInfo("localhost", 8090);
            var alias = new ConnectionInfo("127.0.0.1", 8090);
            var other = new ConnectionInfo("127.0.0.1", 8091);

            assertThat(LeaderAwareness.rosterWalkTargets(List.of(alias, other), current, Set.of(current)))
                    .containsExactly(other);
        }

        // Linux routes all of 127.0.0.0/8 to the loopback interface, so a
        // cluster on one host can put every node on one port.
        @Test
        void shouldWalkDistinctLoopbackNodesThatShareAPort() {
            var first = new ConnectionInfo("127.0.0.1", 8090);
            var second = new ConnectionInfo("127.0.0.2", 8090);
            var third = new ConnectionInfo("127.0.0.3", 8090);

            assertThat(LeaderAwareness.rosterWalkTargets(List.of(first, second, third), second, Set.of(second)))
                    .containsExactly(third, first);
        }

        @Test
        void shouldNotRevisitAnEndpointAlreadyTriedByTheRequest() {
            var first = new ConnectionInfo("iggy-0", 8090);
            var second = new ConnectionInfo("iggy-1", 8091);
            var third = new ConnectionInfo("iggy-2", 8092);

            assertThat(LeaderAwareness.rosterWalkTargets(List.of(first, second, third), second, Set.of(first, second)))
                    .containsExactly(third);
        }

        @Test
        void shouldStopAfterOneCompleteRosterPass() {
            var first = new ConnectionInfo("iggy-0", 8090);
            var second = new ConnectionInfo("iggy-1", 8091);
            var third = new ConnectionInfo("iggy-2", 8092);

            assertThat(LeaderAwareness.rosterWalkTargets(
                            List.of(first, second, third), third, Set.of(first, second, third)))
                    .isEmpty();
        }

        @Test
        void shouldMatchLocalhostAgainstLoopback() {
            assertThat(isSameAddress("localhost", 8090, "127.0.0.1", 8090)).isTrue();
        }

        // Two nodes on one host can listen on 127.0.0.1 and ::1 with one port.
        @Test
        void shouldRejectIpv4LoopbackAgainstIpv6Loopback() {
            assertThat(isSameAddress("127.0.0.1", 8090, "::1", 8090)).isFalse();
        }

        @Test
        void shouldMatchCaseInsensitively() {
            assertThat(isSameAddress("LOCALHOST", 8090, "127.0.0.1", 8090)).isTrue();
            assertThat(isSameAddress("Iggy-Leader", 8091, "iggy-leader", 8091)).isTrue();
        }

        @Test
        void shouldRejectUnspecifiedIpv6AgainstLoopback() {
            assertThat(isSameAddress("[::]", 8090, "[::1]", 8090)).isFalse();
        }

        @Test
        void shouldMatchBracketedIpv6AgainstBareForm() {
            assertThat(isSameAddress("[::1]", 8090, "::1", 8090)).isTrue();
        }

        @Test
        void shouldRejectDifferentPorts() {
            assertThat(isSameAddress("127.0.0.1", 8090, "127.0.0.1", 8091)).isFalse();
        }

        @Test
        void shouldRejectDifferentHosts() {
            assertThat(isSameAddress("192.168.1.1", 8090, "127.0.0.1", 8090)).isFalse();
        }

        @Test
        void shouldRejectDistinctLoopbackAddressesOnTheSamePort() {
            assertThat(isSameAddress("127.0.0.2", 8090, "127.0.0.1", 8090)).isFalse();
        }

        @Test
        void shouldNotRewriteHostnamesEmbeddingLocalhost() {
            // .invalid never resolves (RFC 2606), so only mangling the names
            // into each other could make these compare equal
            assertThat(isSameAddress("mylocalhost.invalid", 8090, "my127.0.0.1.invalid", 8090))
                    .isFalse();
        }
    }

    @Nested
    class FindLeaderElsewhere {

        private static final Duration BUDGET = Duration.ofSeconds(2);
        private static final Duration INTERVAL = Duration.ofMillis(10);

        private final ConnectionInfo currentTarget = new ConnectionInfo("iggy-follower", 8092);

        private Optional<ConnectionInfo> findLeader(Supplier<CompletableFuture<ClusterMetadata>> fetch) {
            return lookUpLeader(fetch).redirect();
        }

        private LeaderAwareness.LeaderLookup lookUpLeader(Supplier<CompletableFuture<ClusterMetadata>> fetch) {
            return LeaderAwareness.findLeaderElsewhere(fetch, currentTarget, BUDGET, INTERVAL)
                    .orTimeout(30, TimeUnit.SECONDS)
                    .join();
        }

        @Test
        void shouldRedirectWithoutPollingWhenLeaderIsKnown() {
            var fetchCount = new AtomicInteger();

            var leader = findLeader(() -> {
                fetchCount.incrementAndGet();
                return CompletableFuture.completedFuture(clusterWithLeaderElsewhere());
            });

            assertThat(leader).contains(new ConnectionInfo("iggy-leader", 8091));
            assertThat(fetchCount).hasValue(1);
        }

        @Test
        void shouldPollThroughLeaderlessElectionUntilLeaderAppears() {
            var fetchCount = new AtomicInteger();

            var leader = findLeader(() -> CompletableFuture.completedFuture(
                    fetchCount.incrementAndGet() < 3 ? leaderlessCluster() : clusterWithLeaderElsewhere()));

            assertThat(leader).contains(new ConnectionInfo("iggy-leader", 8091));
            assertThat(fetchCount).hasValue(3);
        }

        @Test
        void shouldGiveUpOnLeaderlessClusterAfterBudget() {
            var fetchCount = new AtomicInteger();

            var leader = LeaderAwareness.findLeaderElsewhere(
                            () -> {
                                fetchCount.incrementAndGet();
                                return CompletableFuture.completedFuture(leaderlessCluster());
                            },
                            currentTarget,
                            Duration.ofMillis(100),
                            INTERVAL)
                    .orTimeout(30, TimeUnit.SECONDS)
                    .join()
                    .redirect();

            assertThat(leader).isEmpty();
            assertThat(fetchCount.get()).isGreaterThan(1);
        }

        @Test
        void shouldGiveUpImmediatelyWhenMetadataFetchFails() {
            var fetchCount = new AtomicInteger();

            var leader = findLeader(() -> {
                fetchCount.incrementAndGet();
                return CompletableFuture.failedFuture(new IggyConnectionException("connection lost"));
            });

            assertThat(leader).isEmpty();
            assertThat(fetchCount).hasValue(1);
        }

        @Test
        void shouldGiveUpWhenMetadataFetchThrowsSynchronously() {
            var leader = findLeader(() -> {
                throw new IllegalStateException("no connection");
            });

            assertThat(leader).isEmpty();
        }

        @Test
        void shouldRememberEveryNodeTheRosterNamesEvenWhileLeaderless() {
            var lookup = LeaderAwareness.findLeaderElsewhere(
                            () -> CompletableFuture.completedFuture(leaderlessCluster()),
                            currentTarget,
                            Duration.ofMillis(100),
                            INTERVAL)
                    .orTimeout(30, TimeUnit.SECONDS)
                    .join();

            // A leaderless roster still names where the nodes are, and that is
            // what a redial needs.
            assertThat(lookup.redirect()).isEmpty();
            assertThat(lookup.endpoints()).isNotEmpty();
        }

        @Test
        void shouldStayWithoutPollingWhenAlreadyOnLeader() {
            var fetchCount = new AtomicInteger();

            var leader = LeaderAwareness.findLeaderElsewhere(
                            () -> {
                                fetchCount.incrementAndGet();
                                return CompletableFuture.completedFuture(clusterWithLeaderElsewhere());
                            },
                            new ConnectionInfo("iggy-leader", 8091),
                            BUDGET,
                            INTERVAL)
                    .orTimeout(30, TimeUnit.SECONDS)
                    .join()
                    .redirect();

            assertThat(leader).isEmpty();
            assertThat(fetchCount).hasValue(1);
        }
    }

    @Nested
    class NodeTargets {

        // A node with the tcp transport disabled cannot be dialed over tcp, so
        // it must not join the redial candidates: dialing port 0 fails, and it
        // would spend one turn of every rotation.
        @Test
        void shouldSkipNodesWithoutATcpEndpoint() {
            var metadata = cluster(
                    node("tcp-node", "iggy-0", 8091, ClusterNodeRole.Leader, ClusterNodeStatus.Healthy),
                    node("http-only-node", "iggy-1", 0, ClusterNodeRole.Follower, ClusterNodeStatus.Healthy));

            var targets = LeaderAwareness.nodeTargets(metadata);

            assertThat(targets).containsExactly(new ConnectionInfo("iggy-0", 8091));
        }

        // Unhealthy nodes stay: a node that is down now is where the cluster
        // says it lives, and a redial candidate is a place to try, not a
        // promise that it answers.
        @Test
        void shouldKeepUnhealthyNodesThatStillHaveATcpEndpoint() {
            var metadata = cluster(
                    node("leader-node", "iggy-0", 8091, ClusterNodeRole.Leader, ClusterNodeStatus.Healthy),
                    node("down-node", "iggy-1", 8092, ClusterNodeRole.Follower, ClusterNodeStatus.Unreachable));

            var targets = LeaderAwareness.nodeTargets(metadata);

            assertThat(targets).containsExactly(new ConnectionInfo("iggy-0", 8091), new ConnectionInfo("iggy-1", 8092));
        }

        // An inconclusive check names no endpoint, which is what lets the
        // client keep the last roster it read: replacing it with an empty list
        // would erase the candidates exactly when the cluster is unreachable.
        @Test
        void shouldNameNoEndpointWhenTheRosterCannotBeRead() {
            var lookup = LeaderAwareness.LeaderLookup.inconclusive();

            assertThat(lookup.redirect()).isEmpty();
            assertThat(lookup.endpoints()).isEmpty();
        }
    }

    @Nested
    class SameAddress {

        // The redial dedup runs on the Netty event loop, so it compares
        // spellings only. A hostname and the address it resolves to are two
        // candidates there, and one endpoint for the leader check.
        @Test
        void shouldCompareSpellingsWithoutResolving() {
            assertThat(LeaderAwareness.isSameSpelling(
                            new ConnectionInfo("IGGY-0", 8090), new ConnectionInfo("iggy-0", 8090)))
                    .isTrue();
            assertThat(LeaderAwareness.isSameSpelling(
                            new ConnectionInfo("[::1]", 8090), new ConnectionInfo("::1", 8090)))
                    .isTrue();
            assertThat(LeaderAwareness.isSameSpelling(
                            new ConnectionInfo("localhost", 8090), new ConnectionInfo("127.0.0.1", 8090)))
                    .isFalse();
            assertThat(LeaderAwareness.isSameSpelling(
                            new ConnectionInfo("iggy-0", 8090), new ConnectionInfo("iggy-0", 8091)))
                    .isFalse();
        }

        @Test
        void shouldTreatLoopbackSpellingsAsOneEndpointForTheLeaderCheck() {
            assertThat(LeaderAwareness.isSameAddress(
                            new ConnectionInfo("localhost", 8090), new ConnectionInfo("127.0.0.1", 8090)))
                    .isTrue();
        }
    }
}
