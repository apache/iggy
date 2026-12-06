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

package org.apache.iggy.bdd;

import io.cucumber.java.en.Given;
import org.apache.iggy.client.blocking.IggyBaseClient;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;

import java.net.InetAddress;
import java.net.UnknownHostException;

public class BasicMessagingSteps {

    private final TestContext context = new TestContext();

    @Given("I have a running Iggy server")
    public void runningServer() {
        context.serverAddr = TestEnvironment.serverAddress();
        HostPort hostPort = HostPort.parse(context.serverAddr);

        IggyTcpClient client =
                IggyTcpClient.builder().host(hostPort.host).port(hostPort.port).build();

        client.connect();
        client.system().ping();
        context.client = client;
    }

    @Given("I am authenticated as the root user")
    public void authenticatedRootUser() {
        getClient().users().login(TestEnvironment.rootUsername(), TestEnvironment.rootPassword());
    }

    private IggyBaseClient getClient() {
        if (context.client == null) {
            throw new IllegalStateException("Iggy client not initialized");
        }
        return context.client;
    }

    private static final class HostPort {
        private final String host;
        private final int port;

        private HostPort(String host, int port) {
            this.host = host;
            this.port = port;
        }

        private static HostPort parse(String address) {
            String[] parts = address.split(":", 2);
            String host = parts.length > 0 ? parts[0] : "127.0.0.1";
            int port = parts.length > 1 ? Integer.parseInt(parts[1]) : 8090;

            try {
                String resolved = InetAddress.getByName(host).getHostAddress();
                host = resolved;
            } catch (UnknownHostException ignored) {
                // Fall back to provided host if resolution fails.
            }

            return new HostPort(host, port);
        }
    }
}
