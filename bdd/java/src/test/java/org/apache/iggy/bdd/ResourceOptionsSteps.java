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

import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.When;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.stream.StreamOptions;
import org.apache.iggy.stream.StreamUpdate;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertNotNull;

public final class ResourceOptionsSteps {

    // Cucumber builds glue classes without injection, so other steps read this scenario's stream through it.
    private static ResourceOptionsSteps current;

    private IggyTcpClient client;
    private Long streamId;
    private Long createdStreamId;
    private Long topicId;
    private String streamName;
    private byte[] streamKey;

    @Before
    public void begin() {
        current = this;
    }

    @After
    public void close() {
        if (client == null) {
            return;
        }
        if (topicId != null && streamId != null) {
            client.topics().deleteTopic(streamId, topicId);
        }
        if (streamId != null) {
            client.streams().deleteStream(streamId);
        }
        client.close();
    }

    @When("I create a stream named {string} with an encryption key of 32 bytes valued {int}")
    public void createKeyedStream(String name, int value) {
        streamKey = new byte[32];
        Arrays.fill(streamKey, (byte) value);
        var created = client().streams()
                .createStream(
                        name, StreamOptions.builder().encryptionKey(streamKey).build());
        streamId = created.id();
        createdStreamId = streamId;
        streamName = name;
    }

    @When("I create a stream named {string} without an encryption key")
    public void createKeylessStream(String name) {
        var created = client().streams().createStream(name);
        streamId = created.id();
        createdStreamId = streamId;
        streamName = name;
    }

    @When("I create a topic named {string} with {int} partition in the stream")
    public void createTopic(String name, int partitions) {
        var created = client().topics().createTopic(StreamId.of(requireStreamId()), name, partitions);
        topicId = created.id();
    }

    @When("I delete the stream")
    public void deleteStream() {
        client().streams().deleteStream(requireStreamId());
        streamId = null;
    }

    @When("I rename the stream to {string}")
    public void renameStream(String name) {
        client().streams()
                .updateStream(
                        StreamId.of(requireStreamId()),
                        StreamUpdate.builder().name(name).build());
        streamName = name;
    }

    static ResourceOptionsSteps current() {
        return current;
    }

    /** The stream this scenario created, still known after a step deleted it. */
    Long createdStreamId() {
        assertNotNull(createdStreamId);
        return createdStreamId;
    }

    byte[] streamKey() {
        assertNotNull(streamKey);
        return streamKey;
    }

    private IggyTcpClient client() {
        if (client == null) {
            String[] address = TestEnvironment.serverAddress().split(":", 2);
            client = IggyTcpClient.builder()
                    .host(address[0])
                    .port(Integer.parseInt(address[1]))
                    .build();
            client.connect();
            client.users().login(TestEnvironment.rootUsername(), TestEnvironment.rootPassword());
        }
        return client;
    }

    private Long requireStreamId() {
        assertNotNull(streamId);
        return streamId;
    }
}
