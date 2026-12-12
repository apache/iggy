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

package org.apache.iggy.cluster;

import com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.iggy.exception.IggyErrorCode;
import org.apache.iggy.exception.IggyValidationException;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

public sealed interface ClusterRequest {
    ClusterRequestId requestId();

    BigInteger expectedRevision();

    private static void validate(ClusterRequestId id, BigInteger revision) {
        Objects.requireNonNull(id);
        unsigned(revision);
    }

    static void unsigned(BigInteger value) {
        check(value != null && value.signum() >= 0 && value.bitLength() <= 64);
    }

    static void name(String value) {
        if (value == null
                || value.isEmpty()
                || value.getBytes(StandardCharsets.UTF_8).length > 255
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw invalid(IggyErrorCode.INVALID_FORMAT, "Cluster names must contain 1 to 255 UTF-8 bytes");
        }
    }

    private static void u32(long value) {
        check(value >= 0 && value <= 0xffff_ffffL);
    }

    private static void nodeIdInRange(int value) {
        check(value >= 0 && value < 32);
    }

    private static List<Integer> voters(List<Integer> nodes) {
        check(!nodes.isEmpty() && nodes.size() <= 32);
        var copy = List.copyOf(nodes);
        copy.forEach(ClusterRequest::nodeIdInRange);
        return copy;
    }

    private static IggyValidationException invalid(IggyErrorCode code, String reason) {
        return new IggyValidationException(code, code.getCode(), reason, Optional.empty(), Optional.empty());
    }

    static void check(boolean valid) {
        if (!valid) {
            throw invalid(IggyErrorCode.INVALID_COMMAND, "Cluster request argument out of range");
        }
    }

    record AdmitClusterNode(
            ClusterRequestId requestId,
            BigInteger expectedRevision,
            Optional<Integer> requestedSlot,
            ClusterNodeEndpoint endpoint,
            Optional<String> rack,
            String grantVerifier,
            BigInteger expiresAt)
            implements ClusterRequest {
        public AdmitClusterNode {
            validate(requestId, expectedRevision);
            requestedSlot.ifPresent(ClusterRequest::nodeIdInRange);
            Objects.requireNonNull(endpoint);
            rack.ifPresent(ClusterRequest::name);
            unsigned(expiresAt);
            if (grantVerifier == null
                    || grantVerifier.length() != 64
                    || !grantVerifier.chars().allMatch(HexFormat::isHexDigit)) {
                throw invalid(IggyErrorCode.INVALID_FORMAT, "A grant verifier must contain 64 hex characters");
            }
        }

        @Override
        public String toString() {
            return "AdmitClusterNode[requestId=" + requestId + ", grantVerifier=<redacted>]";
        }
    }

    record CancelClusterAdmission(
            ClusterRequestId requestId,
            BigInteger expectedRevision,
            @JsonIgnore BigInteger operationId) implements ClusterRequest {
        public CancelClusterAdmission {
            validate(requestId, expectedRevision);
            unsigned(operationId);
        }
    }

    record MoveClusterPartition(
            ClusterRequestId requestId,
            BigInteger expectedRevision,
            long streamId,
            long topicId,
            long partitionId,
            List<Integer> targetNodes,
            int primaryNode)
            implements ClusterRequest {
        public MoveClusterPartition {
            validate(requestId, expectedRevision);
            u32(streamId);
            u32(topicId);
            u32(partitionId);
            targetNodes = voters(targetNodes);
            nodeIdInRange(primaryNode);
        }
    }

    record EvacuateClusterNode(ClusterRequestId requestId, BigInteger expectedRevision, int nodeId)
            implements ClusterRequest {
        public EvacuateClusterNode {
            validate(requestId, expectedRevision);
            nodeIdInRange(nodeId);
        }
    }

    record RedistributeClusterNodes(ClusterRequestId requestId, BigInteger expectedRevision, List<Integer> nodeIds)
            implements ClusterRequest {
        public RedistributeClusterNodes {
            validate(requestId, expectedRevision);
            nodeIds = voters(nodeIds);
        }
    }

    record ReplaceClusterNode(ClusterRequestId requestId, BigInteger expectedRevision, int nodeId, int spareNodeId)
            implements ClusterRequest {
        public ReplaceClusterNode {
            validate(requestId, expectedRevision);
            nodeIdInRange(nodeId);
            nodeIdInRange(spareNodeId);
        }
    }

    record MaintainClusterNode(ClusterRequestId requestId, BigInteger expectedRevision, int nodeId)
            implements ClusterRequest {
        public MaintainClusterNode {
            validate(requestId, expectedRevision);
            nodeIdInRange(nodeId);
        }
    }

    record PromoteMetadataVoters(
            ClusterRequestId requestId, BigInteger expectedRevision, List<Integer> nodes, int primaryNode)
            implements ClusterRequest {
        public PromoteMetadataVoters {
            validate(requestId, expectedRevision);
            nodes = voters(nodes);
            nodeIdInRange(primaryNode);
        }
    }

    record RemoveMetadataVoter(ClusterRequestId requestId, BigInteger expectedRevision, int node, int primaryNode)
            implements ClusterRequest {
        public RemoveMetadataVoter {
            validate(requestId, expectedRevision);
            nodeIdInRange(node);
            nodeIdInRange(primaryNode);
        }
    }

    record ActivateRelease(ClusterRequestId requestId, BigInteger expectedRevision, long sourceLevel, long targetLevel)
            implements ClusterRequest {
        public ActivateRelease {
            validate(requestId, expectedRevision);
            u32(sourceLevel);
            u32(targetLevel);
        }
    }
}
