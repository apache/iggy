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
import org.apache.iggy.exception.IggyServerException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs only in the CI lane that starts a node that cannot reach quorum and names its address in
 * {@code EXTERNAL_NO_QUORUM_TCP_ADDRESS}.
 */
@EnabledIfEnvironmentVariable(named = "EXTERNAL_NO_QUORUM_TCP_ADDRESS", matches = ".+:\\d+")
class NoQuorumTcpClientTest extends BaseIntegrationTest {

    private static final int TRANSIENT_NOT_ACCEPTED = 58;

    @Test
    void givenNodeWithoutQuorumWhenSigningInShouldFailAsTransientlyNotAccepted() {
        var address = System.getenv("EXTERNAL_NO_QUORUM_TCP_ADDRESS");
        var separator = address.lastIndexOf(':');
        var host = address.substring(0, separator);
        var port = Integer.parseInt(address.substring(separator + 1));

        try (var client = IggyTcpClient.builder().host(host).port(port).build()) {
            client.connect();

            assertThatThrownBy(() -> client.users().login("iggy", "iggy"))
                    .isInstanceOfSatisfying(
                            IggyServerException.class,
                            error -> assertThat(error.getRawErrorCode()).isEqualTo(TRANSIENT_NOT_ACCEPTED));
        }
    }
}
