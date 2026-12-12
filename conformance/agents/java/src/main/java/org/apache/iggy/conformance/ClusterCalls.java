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

package org.apache.iggy.conformance;

import org.apache.iggy.client.async.SystemClient;
import org.apache.iggy.cluster.ClusterNodeEndpoint;
import org.apache.iggy.cluster.ClusterOperationSelector;
import org.apache.iggy.cluster.ClusterRequest;
import org.apache.iggy.cluster.ClusterRequestId;
import org.apache.iggy.system.PageCursor;
import org.apache.iggy.system.PageOrder;
import org.apache.iggy.system.PageQuery;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.List;

final class ClusterCalls {
    private static final JsonMapper JSON = JsonMapper.builder()
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .build();

    private ClusterCalls() {}

    static JsonNode run(Call call, SystemClient client, String method, JsonNode raw) {
        Object result = switch (method) {
            case "get_cluster_identity" -> {
                Args.of(raw);
                yield call.await(client::getClusterIdentity);
            }
            case "get_cluster_members_page" -> {
                Args args = Args.of(raw, "limit", "cursor", "descending", "order");
                yield call.await(() -> client.getClusterMembersPage(page(args)));
            }
            case "get_cluster_operation" -> {
                Args args = Args.of(raw, "selector", "limit", "cursor", "descending", "order");
                yield call.await(() -> client.getClusterOperation(selector(args.required("selector")), page(args)));
            }
            default -> mutation(call, client, method, raw);
        };
        return canonical(JSON.valueToTree(result));
    }

    private static PageQuery page(Args args) {
        var query = PageQuery.builder().descending(args.flag("descending"));
        args.optionalU32("limit").ifPresent(query::limit);
        args.optionalText("cursor").map(PageCursor::parse).ifPresent(query::cursor);
        query.order(
                switch (args.optionalText("order").orElse("id")) {
                    case "id" -> PageOrder.ID;
                    case "created" -> PageOrder.CREATED;
                    default -> throw new IllegalArgumentException("Invalid page order");
                });
        return query.build();
    }

    private static ClusterOperationSelector selector(JsonNode value) {
        if (value.isString() && value.asString().equals("active")) {
            return new ClusterOperationSelector.Active();
        }
        Args fields = Args.of(value, "request", "operation");
        if (fields.has("request") == fields.has("operation")) {
            throw new IllegalArgumentException("Invalid cluster operation selector");
        }
        if (fields.has("operation")) {
            return new ClusterOperationSelector.Operation(Args.u64(fields.required("operation"), "operation"));
        }
        return new ClusterOperationSelector.Request(ClusterRequestId.parse(fields.text("request")));
    }

    private static Object mutation(Call call, SystemClient client, String method, JsonNode raw) {
        String[] fields = switch (method) {
            case "admit_cluster_node" ->
                new String[] {"requested_slot", "endpoint", "rack", "grant_verifier", "expires_at_us"};
            case "cancel_cluster_operation" -> new String[] {"operation_id"};
            case "move_cluster_partition" ->
                new String[] {"stream_id", "topic_id", "partition_id", "target_nodes", "primary_node"};
            case "evacuate_cluster_node", "maintain_cluster_node" -> new String[] {"node_id"};
            case "redistribute_cluster_nodes" -> new String[] {"node_ids"};
            case "replace_cluster_node" -> new String[] {"node_id", "spare_node_id"};
            case "promote_metadata_voters" -> new String[] {"nodes", "primary_node"};
            case "remove_metadata_voter" -> new String[] {"node", "primary_node"};
            case "activate_release" -> new String[] {"source_level", "target_level"};
            default -> throw new Reply.NotSupported("the method " + method);
        };
        var names = new ArrayList<>(List.of(fields));
        names.add("request_id");
        names.add("expected_revision");
        Args args = Args.of(raw, names.toArray(String[]::new));
        var request = ClusterRequestId.parse(args.text("request_id"));
        var revision = Args.u64(args.required("expected_revision"), "expected_revision");
        return switch (method) {
            case "admit_cluster_node" ->
                call.await(() -> client.admitClusterNode(new ClusterRequest.AdmitClusterNode(
                        request,
                        revision,
                        args.optionalU32("requested_slot").map(Math::toIntExact),
                        endpoint(args),
                        args.optionalText("rack"),
                        args.text("grant_verifier"),
                        Args.u64(args.required("expires_at_us"), "expires_at_us"))));
            case "cancel_cluster_operation" ->
                call.await(() -> client.cancelClusterOperation(new ClusterRequest.CancelClusterOperation(
                        request, revision, Args.u64(args.required("operation_id"), "operation_id"))));
            case "move_cluster_partition" ->
                call.await(() -> client.moveClusterPartition(new ClusterRequest.MoveClusterPartition(
                        request,
                        revision,
                        args.u32("stream_id"),
                        args.u32("topic_id"),
                        args.u32("partition_id"),
                        nodes(args, "target_nodes"),
                        Math.toIntExact(args.u32("primary_node")))));
            case "evacuate_cluster_node" ->
                call.await(() -> client.evacuateClusterNode(new ClusterRequest.EvacuateClusterNode(
                        request, revision, Math.toIntExact(args.u32("node_id")))));
            case "redistribute_cluster_nodes" ->
                call.await(() -> client.redistributeClusterNodes(
                        new ClusterRequest.RedistributeClusterNodes(request, revision, nodes(args, "node_ids"))));
            case "replace_cluster_node" ->
                call.await(() -> client.replaceClusterNode(new ClusterRequest.ReplaceClusterNode(
                        request,
                        revision,
                        Math.toIntExact(args.u32("node_id")),
                        Math.toIntExact(args.u32("spare_node_id")))));
            case "maintain_cluster_node" ->
                call.await(() -> client.maintainClusterNode(new ClusterRequest.MaintainClusterNode(
                        request, revision, Math.toIntExact(args.u32("node_id")))));
            case "promote_metadata_voters" ->
                call.await(() -> client.promoteMetadataVoters(new ClusterRequest.PromoteMetadataVoters(
                        request, revision, nodes(args, "nodes"), Math.toIntExact(args.u32("primary_node")))));
            case "remove_metadata_voter" ->
                call.await(() -> client.removeMetadataVoter(new ClusterRequest.RemoveMetadataVoter(
                        request,
                        revision,
                        Math.toIntExact(args.u32("node")),
                        Math.toIntExact(args.u32("primary_node")))));
            case "activate_release" ->
                call.await(() -> client.activateRelease(new ClusterRequest.ActivateRelease(
                        request, revision, args.u32("source_level"), args.u32("target_level"))));
            default -> throw new Reply.NotSupported("the method " + method);
        };
    }

    private static ClusterNodeEndpoint endpoint(Args args) {
        var node = args.object("endpoint", "name", "ip", "tcp", "quic", "http", "websocket", "replica")
                .orElseThrow();
        return new ClusterNodeEndpoint(
                node.text("name"),
                node.text("ip"),
                node.optionalU32("tcp").orElse(0L).intValue(),
                node.optionalU32("quic").orElse(0L).intValue(),
                node.optionalU32("http").orElse(0L).intValue(),
                node.optionalU32("websocket").orElse(0L).intValue(),
                Math.toIntExact(node.u32("replica")));
    }

    private static List<Integer> nodes(Args args, String field) {
        return args.partitionIds(field).orElseThrow().stream()
                .map(Math::toIntExact)
                .toList();
    }

    private static JsonNode canonical(JsonNode value) {
        if (value instanceof ObjectNode object) {
            for (String field : List.copyOf(object.propertyNames())) {
                JsonNode child = object.get(field);
                if (child.isNull()
                        && List.of("next", "activation", "blocker", "store_blocker")
                                .contains(field)) {
                    object.remove(field);
                } else if (child.isBigInteger()) {
                    object.put(field, child.bigIntegerValue().toString());
                } else {
                    canonical(child);
                }
            }
        } else if (value.isArray()) {
            value.forEach(ClusterCalls::canonical);
        }
        return value;
    }
}
