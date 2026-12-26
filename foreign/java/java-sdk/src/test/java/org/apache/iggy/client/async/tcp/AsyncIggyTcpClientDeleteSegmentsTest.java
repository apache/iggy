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

import io.netty.buffer.Unpooled;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Request;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.client.async.tcp.vsr.VsrOperation;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_CLUSTER_METADATA_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_REGISTER;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.client;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.registerBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.serve;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * DeleteSegments wire format: {@code [stream_id:Identifier][topic_id:Identifier][partition_id:u32_le]
 * [segments_count:u32_le]}. The server commits it as a TruncatePartition through metadata consensus and answers with a
 * TruncatePartition reply, whose body starts with a result section.
 */
class AsyncIggyTcpClientDeleteSegmentsTest {

    @ParameterizedTest
    @CsvSource({"3, 5, 0300000005000000", "0, 4294967295, 00000000ffffffff", "4294967295, 0, ffffffff00000000"})
    void shouldSendThePartitionAndTheSegmentsCountAfterTheIdentifiers(
            long partitionId, long segmentsCount, String expectedFields) throws Exception {
        try (ServerSocket socket = new ServerSocket(0, 4, InetAddress.getLoopbackAddress())) {
            List<Request> deletes = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> server = serve(socket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(socket.getLocalPort()));
                }
                if (request.operation() == VsrOperation.DELETE_SEGMENTS) {
                    deletes.add(request);
                    // A result section with no entry, which is a success.
                    return Response.success(
                            VsrOperation.TRUNCATE_PARTITION, Unpooled.buffer().writeIntLE(0));
                }
                throw new IllegalStateException("Unexpected request: " + request);
            });
            AsyncIggyTcpClient client = client(socket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);

                client.partitions()
                        .deleteSegments(StreamId.of(1L), TopicId.of(2L), partitionId, segmentsCount)
                        .get(5, TimeUnit.SECONDS);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            server.get(5, TimeUnit.SECONDS);

            // Each numeric identifier is its kind, its length 4 and the u32 id.
            byte[] expected = HexFormat.of().parseHex("010401000000010402000000" + expectedFields);
            assertThat(deletes).singleElement().extracting(Request::body).isEqualTo(expected);
        }
    }

    @ParameterizedTest
    @CsvSource({"3, -1", "3, 4294967296", "-1, 5", "4294967296, 5", ", 5", "3,"})
    void shouldRefuseAPartitionIdOrASegmentsCountThatDoesNotFitTheWire(Long partitionId, Long segmentsCount) {
        var partitions = new PartitionsTcpClient(() -> {
            throw new AssertionError("a refused delete must not reach a connection");
        });

        assertThatThrownBy(() -> partitions.deleteSegments(StreamId.of(1L), TopicId.of(2L), partitionId, segmentsCount))
                .isInstanceOf(IggyInvalidArgumentException.class);
    }
}
