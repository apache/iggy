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
import org.apache.iggy.exception.IggyErrorCode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.BIND_SESSION_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_CLUSTER_METADATA_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_REGISTER;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.POLL_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.bindBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.client;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.emptyPoll;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.poll;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.registerBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.serve;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.singleNodeMetadata;
import static org.assertj.core.api.Assertions.assertThat;

class SessionProtocolTest {
    private static final int BASELINE = (12 << 10) | 3;
    private static final int CURRENT = (12 << 10) | 5;
    private static final int NEGOTIATED = CURRENT | (1 << 30);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void bindsBeforeRoutingAndFallsBackOnlyAfterAnIncompatibleBind(boolean fallback) throws Exception {
        List<Integer> versions = new CopyOnWriteArrayList<>();
        List<Integer> routes = new CopyOnWriteArrayList<>();
        try (var socket = new ServerSocket(0, 4, InetAddress.getLoopbackAddress())) {
            var server = serve(socket, request -> {
                return respond(request, socket, fallback, versions, routes);
            });
            var client = client(socket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.users().login("iggy", "iggy").get(5, TimeUnit.SECONDS);
                poll(client, Optional.of(0L), false).get(5, TimeUnit.SECONDS);
                assertThat(versions)
                        .isEqualTo(fallback ? List.of(BASELINE, NEGOTIATED, BASELINE) : List.of(BASELINE, NEGOTIATED));
                assertThat(routes).containsExactly(fallback ? 105 : 110);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            server.get(5, TimeUnit.SECONDS);
        }
    }

    private static Response respond(
            Request request, ServerSocket socket, boolean fallback, List<Integer> versions, List<Integer> routes) {
        if (request.operation() == OPERATION_REGISTER) {
            versions.add(protocol(request));
            return Response.success(OPERATION_REGISTER, registerBody(1).setIntLE(16, CURRENT));
        }
        if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
            versions.add(protocol(request));
            if (fallback && protocol(request) == NEGOTIATED) {
                return Response.error(OPERATION_NON_REPLICATED, IggyErrorCode.INCOMPATIBLE_PROTOCOL_VERSION.getCode());
            }
            return Response.success(OPERATION_NON_REPLICATED, bindBody(request));
        }
        if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
            return Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(socket.getLocalPort()));
        }
        if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)) {
            return Response.success(OPERATION_NON_REPLICATED, emptyPoll(0));
        }
        routes.add(request.commandCode());
        var route = Unpooled.buffer().writeLongLE(1);
        if (request.commandCode() == 110) {
            route.writeLongLE(2);
        }
        route.writeLongLE(1).writeIntLE(0).writeIntLE(1).writeByte(0);
        return Response.success(OPERATION_NON_REPLICATED, route);
    }

    private static int protocol(Request request) {
        return ByteBuffer.wrap(request.body()).order(ByteOrder.LITTLE_ENDIAN).getInt();
    }
}
