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

package org.apache.iggy.client.blocking.tcp;

import org.apache.iggy.client.BaseIntegrationTest;
import org.apache.iggy.cluster.ClusterNode;
import org.apache.iggy.cluster.ClusterNodeRole;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs only in the two-node cluster lane of CI, which sets {@code EXTERNAL_CLUSTER}. Either node can
 * lead when the test starts, so the test reads the roles from the cluster metadata first.
 */
@EnabledIfEnvironmentVariable(named = "EXTERNAL_CLUSTER", matches = "true")
class LeaderRedirectionTcpClientTest extends BaseIntegrationTest {

    @Test
    void givenClientOfFollowerWhenSigningInShouldReportLeaderOnReturnAndCloseCleanly() {
        List<ClusterNode> nodes;
        try (var observer =
                IggyTcpClient.builder().host(serverHost()).port(serverTcpPort()).build()) {
            observer.connect();
            observer.users().login("iggy", "iggy");
            nodes = observer.system().getClusterMetadata().nodes();
        }
        var leaderPort = tcpPort(nodes, ClusterNodeRole.Leader);
        var followerPort = tcpPort(nodes, ClusterNodeRole.Follower);

        try (var client =
                IggyTcpClient.builder().host(serverHost()).port(followerPort).build()) {
            client.connect();
            client.users().login("iggy", "iggy");

            assertThat(client.getConnectionInfo().port()).isEqualTo(leaderPort);
            var stream = client.streams().createStream("leader-redirection-" + UUID.randomUUID());
            client.streams().deleteStream(stream.id());
        }
    }

    private static int tcpPort(List<ClusterNode> nodes, ClusterNodeRole role) {
        var matching = nodes.stream().filter(node -> node.role() == role).toList();
        assertThat(matching).hasSize(1);
        return matching.get(0).endpoints().tcp();
    }
}
