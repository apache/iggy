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

package org.apache.iggy.client.blocking.http;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import org.apache.iggy.RustSources;
import org.apache.iggy.client.async.tcp.vsr.VsrRequestEncoder;
import org.apache.iggy.cluster.ClusterId;
import org.apache.iggy.cluster.ClusterMembers;
import org.apache.iggy.cluster.ClusterMutation;
import org.apache.iggy.cluster.ClusterNodeEndpoint;
import org.apache.iggy.cluster.ClusterObservation;
import org.apache.iggy.cluster.ClusterOperation;
import org.apache.iggy.cluster.ClusterOperationSelector;
import org.apache.iggy.cluster.ClusterRequest;
import org.apache.iggy.cluster.ClusterRequestId;
import org.apache.iggy.cluster.JoinGrant;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.exception.IggyValidationException;
import org.apache.iggy.partition.PartitionRoute;
import org.apache.iggy.serde.ClusterDeserializer;
import org.apache.iggy.serde.ClusterSerializer;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageQuery;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.exc.InvalidFormatException;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.math.BigInteger;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ClusterScalingTest {
    private static final ClusterRequestId REQUEST = ClusterRequestId.parse("fedcba98765432100123456789abcdef");
    private static final BigInteger REVISION = BigInteger.ONE.shiftLeft(53).add(BigInteger.ONE);
    private static final BigInteger HIGH = BigInteger.ONE.shiftLeft(63);
    private static final PageQuery FIRST = PageQuery.builder().build();
    private static final Map<String, ClusterOperation.State> MIGRATIONS = Map.of(
            "migration_export_capturing", ClusterOperation.State.IN_PROGRESS,
            "migration_export_sealing", ClusterOperation.State.IN_PROGRESS,
            "migration_export_sealed", ClusterOperation.State.IN_PROGRESS,
            "migration_export_granted", ClusterOperation.State.COMPLETED,
            "migration_export_aborting", ClusterOperation.State.IN_PROGRESS,
            "migration_export_aborted", ClusterOperation.State.CANCELLED,
            "migration_import_closed", ClusterOperation.State.IN_PROGRESS,
            "migration_import_prepared", ClusterOperation.State.IN_PROGRESS,
            "migration_import_opened", ClusterOperation.State.COMPLETED,
            "migration_future_kind", ClusterOperation.State.IN_PROGRESS);
    private static JsonNode fixture;

    @BeforeAll
    static void load() throws IOException {
        fixture = ObjectMapperFactory.getInstance()
                .readTree(RustSources.read("core/common/fixtures/cluster_scaling.json"));
    }

    @Test
    void exposesAGeneratedSecretOnlyExplicitly() {
        var secret = JoinGrant.generateSecret();
        assertThat(secret).hasToString("JoinGrantSecret(<redacted>)");
        assertThat(secret.exposeHex()).matches("[0-9a-f]{64}");
        var id = ClusterId.parse("00000000000000000000000000000007");
        assertThat(JoinGrant.deriveJoinGrantVerifier(id, secret))
                .isEqualTo(JoinGrant.deriveJoinGrantVerifier(id, HexFormat.of().parseHex(secret.exposeHex())));
    }

    @Test
    void derivesGrantVerifiersFromBothClusterIds() {
        var grants = fixture.get("join_grant");
        byte[] secret = HexFormat.of().parseHex(grants.get("secret_hex").asString());
        for (var vector : grants.get("cases")) {
            var id = ClusterId.parse(vector.get("cluster_id_hex").asString());
            assertThat(JoinGrant.deriveJoinGrantVerifier(id, secret))
                    .isEqualTo(vector.get("verifier_hex").asString());
        }
    }

    @Test
    void preservesEpochAndMetadataInBothRouteLayouts() {
        var routes = fixture.get("routes");
        var legacy = read(routes.get("legacy_105_hex"), PartitionRoute::decode);
        var epoch = read(routes.get("epoch_110_hex"), data -> PartitionRoute.decode(data, true));
        assertThat(legacy.metadataOp()).isEqualTo(HIGH);
        assertThat(epoch.incarnation()).isEqualTo(REVISION);
        assertThat(epoch.configurationEpoch())
                .isEqualTo(BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE));
        assertThat(epoch.metadataOp()).isEqualTo(HIGH);
        assertThat(epoch.primaryReplica()).isEqualTo(31);
        assertThatThrownBy(() -> read(routes.get("epoch_110_hex"), PartitionRoute::decode))
                .isInstanceOf(IggyMalformedResponseException.class);
    }

    @Test
    void preservesMemberObservationsAndSelectors() {
        var members = fixture.get("members");
        assertHex(ClusterSerializer.members(FIRST), members.get("request_hex"));
        var result = read(members.get("response_hex"), ClusterDeserializer::members);
        assertThat(result)
                .isEqualTo(
                        ObjectMapperFactory.getInstance().treeToValue(members.get("http_json"), ClusterMembers.class));
        var selectors = fixture.get("operations").get("selectors");
        assertHex(
                ClusterSerializer.operation(new ClusterOperationSelector.Active(), FIRST), selectors.get("active_hex"));
        assertHex(
                ClusterSerializer.operation(new ClusterOperationSelector.Operation(REVISION), FIRST),
                selectors.get("operation_hex"));
        assertHex(
                ClusterSerializer.operation(new ClusterOperationSelector.Request(REQUEST), FIRST),
                selectors.get("request_hex"));
    }

    @Test
    void readsOnlyTheNegotiatedLayoutAndMatchesHttp() {
        var operations = fixture.get("operations");
        for (String key : operations.propertyNames()) {
            if (!key.endsWith("_hex") || key.startsWith("migration_")) {
                continue;
            }
            String name = key.substring(0, key.indexOf("_0_12_"));
            int version = key.contains("0_12_3") ? 12291 : key.contains("0_12_4") ? 12292 : 12293;
            var expected = ObjectMapperFactory.getInstance()
                    .treeToValue(operations.get(name + "_http_json"), ClusterOperation.class);
            var decoded = read(operations.get(key), data -> ClusterDeserializer.operation(data, version | (1 << 30)));
            assertThat(decoded).as(key).isEqualTo(expected);
        }
        assertThatThrownBy(() -> read(
                        operations.get("activation_nonempty_0_12_5_hex"),
                        data -> ClusterDeserializer.operation(data, 12292)))
                .isInstanceOf(IggyMalformedResponseException.class);
        assertThatThrownBy(() -> read(
                        operations.get("evacuation_removed_0_12_4_hex"),
                        data -> ClusterDeserializer.operation(data, 12291)))
                .isInstanceOf(IggyMalformedResponseException.class);
    }

    @Test
    void readsEveryMigrationOverHttpAsAnUnknownKindAndKeepsOtherEnumsStrict() {
        var operations = fixture.get("operations");
        assertThat(operations.propertyNames().stream()
                        .filter(key -> key.startsWith("migration_") && key.endsWith("_http_json")))
                .containsExactlyInAnyOrderElementsOf(MIGRATIONS.keySet().stream()
                        .map(name -> name + "_http_json")
                        .toList());
        var revision = new BigInteger("9007199254741038");
        MIGRATIONS.forEach((name, state) -> {
            boolean imported = name.startsWith("migration_import");
            assertThat(ObjectMapperFactory.getInstance()
                            .treeToValue(operations.get(name + "_http_json"), ClusterOperation.class))
                    .as(name)
                    .isEqualTo(new ClusterOperation(
                            new BigInteger(imported ? "9007199254741043" : "9007199254741033"),
                            REQUEST,
                            ClusterOperation.Kind.UNKNOWN,
                            state,
                            revision,
                            imported ? 31 : 4,
                            BigInteger.valueOf(1_700_000_000_000_000L),
                            BigInteger.ZERO,
                            revision,
                            "0".repeat(32),
                            ClusterOperation.Blocker.NONE,
                            new ClusterObservation(
                                    4,
                                    BigInteger.TWO,
                                    0,
                                    ClusterObservation.Role.PRIMARY,
                                    BigInteger.valueOf(1_700_000_000_000_500L)),
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty(),
                            new Page<>(List.of(), Optional.empty())));
        });
        var unknownState = ((ObjectNode) operations.get("migration_future_kind_http_json")).deepCopy();
        unknownState.put("state", "future_state");
        assertThatThrownBy(() -> ObjectMapperFactory.getInstance().treeToValue(unknownState, ClusterOperation.class))
                .isInstanceOf(InvalidFormatException.class);
    }

    @Test
    void refusesEveryMigrationOverTcpUnderTheProtocolNegotiatedWithAMigrationServer() {
        var operations = fixture.get("operations");
        int protocol = VsrRequestEncoder.negotiatedProtocol(
                fixture.get("protocol").get("migration").asInt());
        assertThat(protocol).isEqualTo(12293 | (1 << 30));
        var keys = operations.propertyNames().stream()
                .filter(key -> key.startsWith("migration_") && key.endsWith("_hex"))
                .toList();
        assertThat(keys)
                .containsExactlyInAnyOrderElementsOf(
                        Stream.concat(MIGRATIONS.keySet().stream(), Stream.of("migration_export_truncated"))
                                .map(name -> name + "_0_12_6_hex")
                                .toList());
        for (String key : keys) {
            assertThatThrownBy(() -> read(operations.get(key), data -> ClusterDeserializer.operation(data, protocol)))
                    .as(key)
                    .isInstanceOf(IggyMalformedResponseException.class);
        }
    }

    @Test
    void encodesEveryClusterActionAndRefusesInvalidNodeAndRequestIds() {
        var endpoint = new ClusterNodeEndpoint("joiner-31", "10.0.0.31", 8090, 8080, 3000, 8092, 8091);
        String verifier = fixture.get("join_grant")
                .get("cases")
                .get(1)
                .get("verifier_hex")
                .asString();
        mutation(
                "admit",
                new ClusterRequest.AdmitClusterNode(
                        REQUEST,
                        REVISION,
                        Optional.of(31),
                        endpoint,
                        Optional.of("rack-z"),
                        verifier,
                        BigInteger.valueOf(1_700_000_060_000_000L)));
        mutation("cancel", new ClusterRequest.CancelClusterOperation(REQUEST, REVISION, HIGH));
        mutation(
                "move_partition",
                new ClusterRequest.MoveClusterPartition(REQUEST, REVISION, 3, 4, 5, List.of(31, 1, 2), 31));
        mutation("evacuate", new ClusterRequest.EvacuateClusterNode(REQUEST, REVISION, 2));
        mutation("redistribute", new ClusterRequest.RedistributeClusterNodes(REQUEST, REVISION, List.of(3, 31)));
        mutation("replace", new ClusterRequest.ReplaceClusterNode(REQUEST, REVISION, 2, 31));
        mutation("maintain", new ClusterRequest.MaintainClusterNode(REQUEST, REVISION, 1));
        mutation("promote_voters", new ClusterRequest.PromoteMetadataVoters(REQUEST, REVISION, List.of(31, 4), 31));
        mutation("remove_voter", new ClusterRequest.RemoveMetadataVoter(REQUEST, REVISION, 2, 0));
        mutation("activate_release", new ClusterRequest.ActivateRelease(REQUEST, REVISION, 1, 2));
        var response = fixture.get("mutations");
        var mutation = read(response.get("response_hex"), ClusterDeserializer::mutation);
        assertThat(mutation)
                .isEqualTo(ObjectMapperFactory.getInstance()
                        .treeToValue(response.get("response_http_json"), ClusterMutation.class));
        assertThatThrownBy(() -> ClusterRequestId.parse("not-hex")).isInstanceOf(IggyInvalidArgumentException.class);
        assertThatThrownBy(() -> new ClusterRequestId(BigInteger.ZERO)).isInstanceOf(IggyValidationException.class);
        assertThatThrownBy(() -> new ClusterRequest.MaintainClusterNode(REQUEST, REVISION, 32))
                .isInstanceOf(IggyValidationException.class);
    }

    private static void mutation(String name, ClusterRequest request) {
        assertHex(ClusterSerializer.mutation(request), fixture.get("mutations").get(name + "_hex"));
    }

    private static void assertHex(ByteBuf data, JsonNode expected) {
        try {
            assertThat(ByteBufUtil.hexDump(data)).isEqualTo(expected.asString());
        } finally {
            data.release();
        }
    }

    private static <T> T read(JsonNode hex, Function<ByteBuf, T> decode) {
        var data = Unpooled.wrappedBuffer(HexFormat.of().parseHex(hex.asString()));
        try {
            return decode.apply(data);
        } finally {
            data.release();
        }
    }
}
