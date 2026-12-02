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
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.stream.StreamBase;
import org.apache.iggy.stream.StreamDetails;
import org.apache.iggy.stream.StreamUpdate;
import org.apache.iggy.topic.TopicDetails;

import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    @Given("I have no streams in the system")
    public void noStreamsInSystem() {
        List<StreamBase> streams = getClient().streams().getStreams();
        assertTrue(streams.isEmpty(), "System should have no streams initially");
    }

    @When("I create a stream with name {string}")
    public void createStream(String streamName) {
        StreamDetails stream = getClient().streams().createStream(streamName);
        context.lastStreamId = stream.id();
        context.lastStreamName = stream.name();
    }

    @Then("the stream should be created successfully")
    public void streamCreatedSuccessfully() {
        assertNotNull(context.lastStreamId, "Stream should have been created");
    }

    @Then("the stream should have name {string}")
    public void streamHasName(String streamName) {
        assertEquals(streamName, context.lastStreamName, "Stream should have expected name");
        Optional<StreamDetails> stream = getClient().streams().getStream(context.lastStreamId);
        assertTrue(stream.isPresent(), "Stream should exist");
        assertEquals(streamName, stream.get().name(), "Stream should have expected name");
    }

    @Given("a stream with name {string} exists")
    public void streamExists(String streamName) {
        createStream(streamName);
    }

    @When("I get the stream by its numeric ID")
    public void getStreamByNumericId() {
        Optional<StreamDetails> stream = getClient().streams().getStream(context.lastStreamId);
        context.lastStreamName = stream.map(StreamDetails::name).orElse(null);
    }

    @Then("the returned stream should have name {string}")
    public void returnedStreamHasName(String streamName) {
        assertEquals(streamName, context.lastStreamName, "Stream should have expected name");
    }

    @When("I list all streams")
    public void listAllStreams() {
        List<StreamBase> streams = getClient().streams().getStreams();
        context.lastStreamWasFound =
                streams.stream().anyMatch(stream -> stream.id().equals(context.lastStreamId));
    }

    @Then("the stream list should contain the created stream")
    public void streamListContainsCreatedStream() {
        assertTrue(context.lastStreamWasFound, "Stream list should contain the created stream");
    }

    @When("I update the stream name to {string}")
    public void updateStreamName(String streamName) {
        getClient()
                .streams()
                .updateStream(
                        context.lastStreamId,
                        StreamUpdate.builder().name(streamName).build());
    }

    @Then("getting the stream by its numeric ID should return name {string}")
    public void getStreamReturnsName(String streamName) {
        getStreamByNumericId();
        returnedStreamHasName(streamName);
    }

    @When("I delete the stream by its numeric ID")
    public void deleteStreamByNumericId() {
        getClient().streams().deleteStream(context.lastStreamId);
    }

    @Then("getting the stream by its numeric ID should return no stream")
    public void getStreamReturnsNoStream() {
        // The assertion is "not the stream we deleted", not "nothing at this id":
        // the server hands out the lowest free stream id, so once these scenarios
        // run concurrently against one server a fresh create can legitimately
        // occupy the deleted stream's id. Named, so a missing pre-value fails
        // here instead of making the comparison below vacuously true.
        assertNotNull(context.lastStreamName, "Stream should have been created");
        Optional<StreamDetails> stream = getClient().streams().getStream(context.lastStreamId);
        assertTrue(
                stream.isEmpty() || !stream.get().name().equals(context.lastStreamName),
                "Deleted stream should not be returned");
    }

    @When("I create a topic with name {string} in stream {int} with {int} partitions")
    public void createTopic(String topicName, int streamId, int partitions) {
        TopicDetails topic = getClient().topics().createTopic((long) streamId, topicName, (long) partitions);

        context.lastTopicId = topic.id();
        context.lastTopicName = topic.name();
        context.lastTopicPartitions = topic.partitionsCount();
    }

    @Then("the topic should be created successfully")
    public void topicCreatedSuccessfully() {
        assertNotNull(context.lastTopicId, "Topic should have been created");
    }

    @Then("the topic should have name {string}")
    public void topicHasName(String topicName) {
        assertEquals(topicName, context.lastTopicName, "Topic should have expected name");
    }

    @Then("the topic should have {int} partitions")
    public void topicHasPartitions(int partitions) {
        assertEquals((long) partitions, context.lastTopicPartitions, "Topic should have expected partitions");
    }

    @When("I send {int} messages to stream {int}, topic {int}, partition {int}")
    public void sendMessages(int messageCount, int streamId, int topicId, int partitionId) {
        List<Message> messages = new ArrayList<>();
        for (int i = 0; i < messageCount; i++) {
            String content = "test message " + i;
            messages.add(Message.of(content));
        }

        getClient()
                .messages()
                .sendMessages((long) streamId, (long) topicId, Partitioning.partitionId((long) partitionId), messages);

        if (!messages.isEmpty()) {
            context.lastSentMessage = "test message " + (messageCount - 1);
        }
    }

    @When("I send an empty message to stream {int}, topic {int}, partition {int}")
    public void sendEmptyMessage(int streamId, int topicId, int partitionId) {
        getClient()
                .messages()
                .sendMessages(
                        (long) streamId,
                        (long) topicId,
                        Partitioning.partitionId((long) partitionId),
                        List.of(Message.of("")));

        context.lastSentMessage = "";
    }

    @Then("all messages should be sent successfully")
    public void messagesSentSuccessfully() {
        assertNotNull(context.lastSentMessage, "Last sent message should be captured");
    }

    @When("I poll messages from stream {int}, topic {int}, partition {int} starting from offset {int}")
    public void pollMessages(int streamId, int topicId, int partitionId, int startOffset) {
        context.lastPolledMessages = getClient()
                .messages()
                .pollMessages(
                        (long) streamId,
                        (long) topicId,
                        Optional.of((long) partitionId),
                        0L,
                        PollingStrategy.offset(BigInteger.valueOf(startOffset)),
                        100L,
                        true);
    }

    @Then("I should receive {int} messages")
    public void shouldReceiveMessages(int expectedCount) {
        assertNotNull(context.lastPolledMessages, "Should have polled messages");
        assertEquals(expectedCount, context.lastPolledMessages.messages().size(), "Message count should match");
    }

    @Then("the messages should have sequential offsets from {int} to {int}")
    public void messagesHaveSequentialOffsets(int startOffset, int endOffset) {
        assertNotNull(context.lastPolledMessages, "Should have polled messages");

        var messages = context.lastPolledMessages.messages();
        for (int i = 0; i < messages.size(); i++) {
            BigInteger expectedOffset = BigInteger.valueOf(startOffset + i);
            assertEquals(expectedOffset, messages.get(i).header().offset(), "Offsets should be sequential");
        }

        assertFalse(messages.isEmpty(), "Should have at least one message");
        BigInteger lastOffset = messages.get(messages.size() - 1).header().offset();
        assertEquals(BigInteger.valueOf(endOffset), lastOffset, "Last offset should match");
    }

    @Then("each message should have the expected payload content")
    public void messagesHaveExpectedPayload() {
        assertNotNull(context.lastPolledMessages, "Should have polled messages");

        var messages = context.lastPolledMessages.messages();
        for (int i = 0; i < messages.size(); i++) {
            String expectedPayload = "test message " + i;
            String actualPayload = new String(messages.get(i).payload(), StandardCharsets.UTF_8);
            assertEquals(expectedPayload, actualPayload, "Payload should match expected content");
        }
    }

    @Then("the last polled message should match the last sent message")
    public void lastPolledMessageMatchesSent() {
        assertNotNull(context.lastSentMessage, "Should have a sent message to compare");
        assertNotNull(context.lastPolledMessages, "Should have polled messages");

        var messages = context.lastPolledMessages.messages();
        assertFalse(messages.isEmpty(), "Should have at least one polled message");

        String lastPayload = new String(messages.get(messages.size() - 1).payload(), StandardCharsets.UTF_8);
        assertEquals(context.lastSentMessage, lastPayload, "Last message should match sent message");
    }

    @Then("the last polled message should have an empty payload")
    public void lastPolledMessageHasEmptyPayload() {
        assertNotNull(context.lastPolledMessages, "Should have polled messages");

        var messages = context.lastPolledMessages.messages();
        assertFalse(messages.isEmpty(), "Should have at least one polled message");

        var lastMessage = messages.get(messages.size() - 1);
        assertEquals(0, lastMessage.payload().length, "Last message payload should be empty");
        assertEquals(0L, lastMessage.header().payloadLength(), "Last message payload length should be 0");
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

    @Given("I have a cluster node that cannot reach quorum")
    public void clusterNodeWithoutQuorum() {
        HostPort hostPort = HostPort.parse(TestEnvironment.noQuorumAddress());

        IggyTcpClient client =
                IggyTcpClient.builder().host(hostPort.host).port(hostPort.port).build();

        client.connect();
        context.client = client;
    }

    @When("I sign out")
    public void signOut() {
        getClient().users().logout();
    }

    @When("I request the stream with ID {int}")
    public void requestStream(int streamId) {
        recordCallError(() -> getClient().streams().getStream((long) streamId));
    }

    @When("I sign in to that node as the root user")
    public void signInToNode() {
        recordCallError(
                () -> getClient().users().login(TestEnvironment.rootUsername(), TestEnvironment.rootPassword()));
    }

    @Then("the call should fail with error code {int}")
    public void callFailsWithCode(int code) {
        assertTrue(
                context.lastCallError instanceof IggyServerException,
                "Expected an Iggy server error, got " + context.lastCallError);
        IggyServerException error = (IggyServerException) context.lastCallError;
        assertEquals(code, error.getRawErrorCode());
    }

    private void recordCallError(Runnable call) {
        try {
            call.run();
            context.lastCallError = null;
        } catch (RuntimeException error) {
            context.lastCallError = error;
        }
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
