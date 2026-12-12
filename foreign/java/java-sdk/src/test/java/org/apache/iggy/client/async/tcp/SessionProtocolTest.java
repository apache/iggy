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
import org.apache.iggy.RustSources;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Request;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.cluster.ClusterOperation;
import org.apache.iggy.cluster.ClusterOperationSelector;
import org.apache.iggy.consumergroup.Consumer;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.serde.CommandCode;
import org.apache.iggy.system.PageQuery;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.BIND_SESSION_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.GET_CLUSTER_METADATA_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_NON_REPLICATED;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.OPERATION_REGISTER;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.POLL_CODE;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.assertServerError;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.bindBody;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.client;
import static org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.clusterMetadata;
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

    @Test
    void decodesStatusWithTheProtocolOfTheReplicaThatAnsweredAfterFailover() throws Exception {
        String fixture = RustSources.read("core/common/fixtures/cluster_scaling.json");
        var activation =
                JsonMapper.builder().build().readTree(fixture).get("operations").get("activation_nonempty_0_12_5_hex");
        byte[] body = HexFormat.of().parseHex(activation.asString());
        int status = CommandCode.System.GET_CLUSTER_OPERATION.getValue();
        var moved = new AtomicBoolean();
        var loopback = InetAddress.getLoopbackAddress();
        try (var first = new ServerSocket(0, 4, loopback);
                var second = new ServerSocket(0, 4, loopback)) {
            int oldPort = first.getLocalPort();
            int newPort = second.getLocalPort();
            var oldLeader = serve(first, request -> {
                if (request.is(status, OPERATION_NON_REPLICATED)) {
                    moved.set(true);
                    return Response.error(OPERATION_NON_REPLICATED, AsyncTcpConnection.NOT_PRIMARY);
                }
                return clusterReply(request, oldPort, newPort, moved.get() ? newPort : oldPort, BASELINE);
            });
            var newLeader = serve(second, request -> {
                if (request.is(status, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, Unpooled.wrappedBuffer(body));
                }
                return clusterReply(request, oldPort, newPort, newPort, CURRENT);
            });
            var client = client(first);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                var result = client.system()
                        .getClusterOperation(
                                new ClusterOperationSelector.Active(),
                                PageQuery.builder().build())
                        .get(5, TimeUnit.SECONDS);
                assertThat(moved).isTrue();
                assertThat(result.kind()).isEqualTo(ClusterOperation.Kind.RELEASE_ACTIVATION);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            oldLeader.get(5, TimeUnit.SECONDS);
            newLeader.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void retriesAnUncachedAliasOnThePrimaryAfterTheCoordinatorRepeatsARefusedRoute() throws Exception {
        var loopback = InetAddress.getLoopbackAddress();
        var probes = new AtomicInteger();
        var polls = new AtomicInteger();
        int route = CommandCode.Messages.GET_PARTITION_EPOCH_ROUTE.getValue();
        int refused = IggyErrorCode.UNAUTHORIZED.getCode();
        try (var first = new ServerSocket(0, 4, loopback);
                var second = new ServerSocket(0, 4, loopback)) {
            int coordinator = first.getLocalPort();
            int primary = second.getLocalPort();
            var leader = serve(
                    first,
                    request -> request.is(route, OPERATION_NON_REPLICATED)
                            ? movedRoute()
                            : clusterReply(request, coordinator, primary, coordinator, CURRENT));
            var replica = serve(second, request -> {
                if (request.is(route, OPERATION_NON_REPLICATED)) {
                    return probes.incrementAndGet() == 1
                            ? Response.error(OPERATION_NON_REPLICATED, refused)
                            : movedRoute();
                }
                if (request.is(POLL_CODE, OPERATION_NON_REPLICATED)) {
                    return polls.incrementAndGet() == 1
                            ? Response.error(OPERATION_NON_REPLICATED, AsyncTcpConnection.NOT_PRIMARY)
                            : Response.success(OPERATION_NON_REPLICATED, emptyPoll(0));
                }
                return clusterReply(request, coordinator, primary, coordinator, CURRENT);
            });
            var client = client(first);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);
                assertServerError(poll(client, Optional.of(0L), false), refused);
                client.messages()
                        .pollMessages(
                                StreamId.of(1L),
                                TopicId.of("events"),
                                Optional.of(0L),
                                Consumer.group(ConsumerId.of(7L)),
                                PollingStrategy.next(),
                                1L,
                                false)
                        .get(5, TimeUnit.SECONDS);
                assertThat(probes).hasValue(2);
                assertThat(polls).hasValue(2);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            leader.get(5, TimeUnit.SECONDS);
            replica.get(5, TimeUnit.SECONDS);
        }
    }

    private static Response movedRoute() {
        var route = Unpooled.buffer()
                .writeLongLE(7)
                .writeLongLE(2)
                .writeLongLE(10)
                .writeIntLE(0)
                .writeIntLE(1)
                .writeByte(1);
        return Response.success(OPERATION_NON_REPLICATED, route);
    }

    private static Response clusterReply(Request request, int first, int second, int leader, int version) {
        if (request.operation() == OPERATION_REGISTER) {
            return Response.success(OPERATION_REGISTER, registerBody(1).setIntLE(16, version));
        }
        if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
            return Response.success(OPERATION_NON_REPLICATED, bindBody(request).setIntLE(16, version));
        }
        if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
            return Response.success(OPERATION_NON_REPLICATED, clusterMetadata(first, second, leader));
        }
        throw new AssertionError(request);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void usesTheAdvertisedVersionAndPropagatesAnIncompatibleBind(boolean refused) throws Exception {
        List<Integer> versions = new CopyOnWriteArrayList<>();
        List<Integer> routes = new CopyOnWriteArrayList<>();
        try (var socket = new ServerSocket(0, 4, InetAddress.getLoopbackAddress())) {
            var server = serve(socket, request -> {
                return respond(request, socket, refused, versions, routes);
            });
            var client = client(socket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                var login = client.users().login("iggy", "iggy");
                if (refused) {
                    assertServerError(login, IggyErrorCode.INCOMPATIBLE_PROTOCOL_VERSION.getCode());
                    assertThat(routes).isEmpty();
                } else {
                    login.get(5, TimeUnit.SECONDS);
                    poll(client, Optional.of(0L), false).get(5, TimeUnit.SECONDS);
                    assertThat(routes).containsExactly(110);
                }
                assertThat(versions).containsExactly(BASELINE, NEGOTIATED);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
            }
            server.get(5, TimeUnit.SECONDS);
        }
    }

    private static Response respond(
            Request request, ServerSocket socket, boolean refused, List<Integer> versions, List<Integer> routes) {
        if (request.operation() == OPERATION_REGISTER) {
            versions.add(protocol(request));
            return Response.success(OPERATION_REGISTER, registerBody(1).setIntLE(16, CURRENT));
        }
        if (request.is(BIND_SESSION_CODE, OPERATION_NON_REPLICATED)) {
            versions.add(protocol(request));
            if (refused && protocol(request) == NEGOTIATED) {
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
