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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Request;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientTransientFailoverTest.Response;
import org.apache.iggy.cluster.ClusterIdentity;
import org.apache.iggy.cluster.ClusterUid;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.serde.CommandCode;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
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
 * GetClusterIdentity wire format: an empty request that is not replicated, answered with
 * {@code [name_len:u32][name][geo_origin_len:u32][geo_origin][has_cluster_uid:u8][cluster_uid:u128]}.
 */
class AsyncIggyTcpClientClusterIdentityTest {

    private static final int GET_CLUSTER_IDENTITY_CODE = 19;
    // The reply of {name: "c", geo_origin: "dc", cluster_uid: 0x0102}, as the Rust encoder writes it.
    private static final String GOLDEN_IDENTITY =
            "01000000" + "63" + "02000000" + "6463" + "01" + "0201" + "00".repeat(14);

    @Test
    void shouldUseTheCodeOfTheRustCommand() {
        assertThat(CommandCode.System.GET_CLUSTER_IDENTITY.getValue()).isEqualTo(GET_CLUSTER_IDENTITY_CODE);
    }

    @Test
    void shouldSendAnEmptyReadThatIsNotReplicatedAndDecodeItsAnswer() throws Exception {
        List<Request> identities = new CopyOnWriteArrayList<>();

        ClusterIdentity identity = identityFrom(HexFormat.of().parseHex(GOLDEN_IDENTITY), identities);

        assertThat(identities).singleElement().extracting(Request::body).isEqualTo(new byte[0]);
        assertThat(identity)
                .isEqualTo(new ClusterIdentity(
                        "c", Optional.of("dc"), Optional.of(new ClusterUid(BigInteger.valueOf(0x0102)))));
    }

    @Test
    void shouldReportAClusterWithoutAnOriginOrAUid() throws Exception {
        ByteBuf answer = Unpooled.buffer();
        answer.writeIntLE(1).writeByte('c').writeIntLE(0).writeByte(0).writeZero(16);
        byte[] body = new byte[answer.readableBytes()];
        answer.readBytes(body);

        ClusterIdentity identity = identityFrom(body, new CopyOnWriteArrayList<>());

        assertThat(identity).isEqualTo(new ClusterIdentity("c", Optional.empty(), Optional.empty()));
    }

    @Test
    void shouldRefuseAnAnswerThatEndsInsideItsClusterUid() {
        byte[] golden = HexFormat.of().parseHex(GOLDEN_IDENTITY);
        byte[] truncated = Arrays.copyOf(golden, golden.length - 1);

        assertThatThrownBy(() -> identityFrom(truncated, new CopyOnWriteArrayList<>()))
                .hasCauseInstanceOf(IggyMalformedResponseException.class);
    }

    private static ClusterIdentity identityFrom(byte[] answer, List<Request> identities) throws Exception {
        try (ServerSocket socket = new ServerSocket(0, 4, InetAddress.getLoopbackAddress())) {
            CompletableFuture<Void> server = serve(socket, request -> {
                if (request.operation() == OPERATION_REGISTER) {
                    return Response.success(OPERATION_REGISTER, registerBody(1));
                }
                if (request.is(GET_CLUSTER_METADATA_CODE, OPERATION_NON_REPLICATED)) {
                    return Response.success(OPERATION_NON_REPLICATED, singleNodeMetadata(socket.getLocalPort()));
                }
                if (request.is(GET_CLUSTER_IDENTITY_CODE, OPERATION_NON_REPLICATED)) {
                    identities.add(request);
                    return Response.success(OPERATION_NON_REPLICATED, Unpooled.wrappedBuffer(answer));
                }
                throw new IllegalStateException("Unexpected request: " + request);
            });
            AsyncIggyTcpClient client = client(socket);
            try {
                client.connect().get(5, TimeUnit.SECONDS);
                client.login().get(5, TimeUnit.SECONDS);

                return client.system().getClusterIdentity().get(5, TimeUnit.SECONDS);
            } finally {
                client.close().get(5, TimeUnit.SECONDS);
                server.get(5, TimeUnit.SECONDS);
            }
        }
    }
}
