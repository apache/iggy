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

package org.apache.iggy.serde;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.iggy.cluster.ClusterOperationSelector;
import org.apache.iggy.cluster.ClusterRequest;
import org.apache.iggy.cluster.ClusterRequestId;
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.PageQuery;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;

public final class ClusterSerializer {
    private ClusterSerializer() {}

    public static ByteBuf members(PageQuery query) {
        query.validate();
        return BytesSerializer.toPageRequest(new NamedPageQuery(query));
    }

    public static ByteBuf operation(ClusterOperationSelector selector, PageQuery query) {
        var page = members(query);
        var body = Unpooled.buffer(17 + page.readableBytes());
        try {
            if (selector instanceof ClusterOperationSelector.Active) {
                body.writeByte(0);
            } else if (selector instanceof ClusterOperationSelector.Operation operation) {
                body.writeByte(1).writeLongLE(operation.operationId().longValue());
            } else if (selector instanceof ClusterOperationSelector.Request request) {
                requestId(body.writeByte(2), request.requestId());
            } else {
                throw new IllegalArgumentException("A cluster operation selector is required");
            }
            return body.writeBytes(page);
        } catch (RuntimeException error) {
            body.release();
            throw error;
        } finally {
            page.release();
        }
    }

    public static ByteBuf mutation(ClusterRequest request) {
        var body = Unpooled.buffer();
        try {
            requestId(body, request.requestId());
            body.writeLongLE(request.expectedRevision().longValue());
            action(body, request);
            return body;
        } catch (RuntimeException error) {
            body.release();
            throw error;
        }
    }

    private static void action(ByteBuf body, ClusterRequest request) {
        if (request instanceof ClusterRequest.AdmitClusterNode admission) {
            admit(body.writeByte(1), admission);
        } else if (request instanceof ClusterRequest.CancelClusterOperation cancel) {
            body.writeByte(2).writeLongLE(cancel.operationId().longValue());
        } else if (request instanceof ClusterRequest.MoveClusterPartition move) {
            body.writeByte(3)
                    .writeIntLE((int) move.streamId())
                    .writeIntLE((int) move.topicId())
                    .writeIntLE((int) move.partitionId());
            nodes(body, move.targetNodes());
            body.writeByte(move.primaryNode());
        } else if (request instanceof ClusterRequest.EvacuateClusterNode evacuation) {
            body.writeByte(8).writeByte(evacuation.nodeId());
        } else if (request instanceof ClusterRequest.RedistributeClusterNodes distribution) {
            nodes(body.writeByte(9), distribution.nodeIds());
        } else if (request instanceof ClusterRequest.ReplaceClusterNode replacement) {
            body.writeByte(10).writeByte(replacement.nodeId()).writeByte(replacement.spareNodeId());
        } else if (request instanceof ClusterRequest.MaintainClusterNode maintenance) {
            body.writeByte(11).writeByte(maintenance.nodeId());
        } else {
            metadataAction(body, request);
        }
    }

    private static void metadataAction(ByteBuf body, ClusterRequest request) {
        if (request instanceof ClusterRequest.PromoteMetadataVoters promotion) {
            nodes(body.writeByte(16), promotion.nodes());
            body.writeByte(promotion.primaryNode());
        } else if (request instanceof ClusterRequest.RemoveMetadataVoter removal) {
            body.writeByte(17).writeByte(removal.node()).writeByte(removal.primaryNode());
        } else if (request instanceof ClusterRequest.ActivateRelease activation) {
            body.writeByte(18).writeIntLE((int) activation.sourceLevel()).writeIntLE((int) activation.targetLevel());
        } else {
            throw new IllegalArgumentException("A cluster action is required");
        }
    }

    private static void admit(ByteBuf body, ClusterRequest.AdmitClusterNode admission) {
        var endpoint = admission.endpoint();
        body.writeByte(admission.requestedSlot().orElse(255));
        name(body, endpoint.name());
        name(body, endpoint.ip());
        body.writeShortLE(endpoint.tcp())
                .writeShortLE(endpoint.quic())
                .writeShortLE(endpoint.http())
                .writeShortLE(endpoint.websocket())
                .writeShortLE(endpoint.replica());
        name(body, admission.rack().orElse(""));
        body.writeBytes(HexFormat.of().parseHex(admission.grantVerifier()));
        body.writeLongLE(admission.expiresAt().longValue());
    }

    private static void name(ByteBuf body, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        body.writeByte(bytes.length).writeBytes(bytes);
    }

    private static void requestId(ByteBuf body, ClusterRequestId id) {
        body.writeLongLE(id.value().longValue())
                .writeLongLE(id.value().shiftRight(Long.SIZE).longValue());
    }

    private static void nodes(ByteBuf body, List<Integer> nodes) {
        body.writeByte(nodes.size());
        nodes.forEach(body::writeByte);
    }
}
