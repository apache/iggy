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
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.apache.iggy.client.blocking.IggyBaseClient;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyServerException;

import java.net.InetAddress;
import java.net.UnknownHostException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

    @When("I send a raw command with code {int} and an empty payload")
    public void sendRawCommand(int code) {
        try {
            context.lastRawResponse = getClient().sendBinaryRequest(code, new byte[0]);
            context.lastRawError = null;
        } catch (RuntimeException error) {
            context.lastRawResponse = null;
            context.lastRawError = error;
        }
    }

    @When("I send a raw command with code {int} and an empty payload to replica {int}")
    public void sendRawCommandToReplica(int code, int replica) {
        try {
            context.lastRawResponse = getClient().sendBinaryRequestToReplica(code, new byte[0], replica);
            context.lastRawError = null;
        } catch (RuntimeException error) {
            context.lastRawResponse = null;
            context.lastRawError = error;
        }
    }

    @Then("the raw command should succeed with an empty response")
    public void rawCommandSucceedsWithEmptyResponse() {
        assertNull(context.lastRawError, "Raw command should succeed");
        assertNotNull(context.lastRawResponse, "Raw response should be present");
        assertEquals(0, context.lastRawResponse.length, "Raw response should be empty");
    }

    @Then("the raw command should succeed with a non-empty response")
    public void rawCommandSucceedsWithNonEmptyResponse() {
        assertNull(context.lastRawError, "Raw command should succeed");
        assertNotNull(context.lastRawResponse, "Raw response should be present");
        assertTrue(context.lastRawResponse.length > 0, "Raw response should not be empty");
    }

    @Then("the raw command should fail with an invalid command error")
    public void rawCommandFailsWithInvalidCommand() {
        assertNull(context.lastRawResponse, "Raw response should be absent");
        assertTrue(context.lastRawError instanceof IggyServerException, "Expected an Iggy server error");
        IggyServerException error = (IggyServerException) context.lastRawError;
        assertEquals(IggyErrorCode.INVALID_COMMAND, error.getErrorCode());
    }

    @Then("the raw command should fail with an invalid identifier error")
    public void rawCommandFailsWithInvalidIdentifier() {
        assertNull(context.lastRawResponse, "Raw response should be absent");
        assertTrue(context.lastRawError instanceof IggyServerException, "Expected an Iggy server error");
        IggyServerException error = (IggyServerException) context.lastRawError;
        assertEquals(IggyErrorCode.INVALID_IDENTIFIER, error.getErrorCode());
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
