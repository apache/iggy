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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonValue;
import org.apache.iggy.exception.IggyMalformedResponseException;
import org.apache.iggy.system.Page;
import tools.jackson.databind.JsonNode;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public record ClusterOperation(
        BigInteger operationId,
        ClusterRequestId requestId,
        String kind,
        String state,
        BigInteger revision,
        int nodeId,
        BigInteger createdAt,
        BigInteger expiresAt,
        BigInteger updatedOp,
        String boundIncarnation,
        String blocker,
        ClusterObservation observation,
        Optional<Placement> placement,
        Optional<Metadata> metadata,
        Optional<Activation> activation,
        Page<Group> groups) {

    public record Placement(
            String phase,
            BigInteger operationRevision,
            List<Integer> subjectNodes,
            List<Integer> awaitingVoters,
            BigInteger groupsRemaining,
            long movesInFlight,
            BigInteger movesStarted,
            BigInteger movesCompleted,
            BigInteger movesAbandoned,
            BigInteger lastProgressOp,
            Optional<BigInteger> blockedGroup,
            Optional<Integer> blockedNode,
            List<String> choices,
            boolean cancellable,
            Optional<Stop> stop) {}

    @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "kind")
    @JsonSubTypes({
        @JsonSubTypes.Type(value = Removed.class, name = "removed"),
        @JsonSubTypes.Type(value = Assessed.class, name = "assessed")
    })
    public sealed interface Stop {
        int nodeId();
    }

    public record Removed(int nodeId, String incarnation, BigInteger decidedOp) implements Stop {}

    public record Assessed(int nodeId, boolean safe, long primaries, BigInteger revision) implements Stop {}

    public record Metadata(
            String phase,
            BigInteger targetEpoch,
            List<Integer> sourceVoters,
            List<Integer> targetVoters,
            int primaryNode,
            List<Integer> stagedNodes,
            BigInteger cutOp,
            BigInteger confirmOp) {}

    public record Activation(
            long sourceLevel,
            long targetLevel,
            BigInteger groupsTotal,
            BigInteger groupsCrossed,
            BigInteger usedEntries,
            BigInteger reservedEntries,
            BigInteger remainingEntries,
            BigInteger usedBytes,
            BigInteger reservedBytes,
            BigInteger remainingBytes,
            Optional<ActivationBlocker> blocker) {}

    public record ActivationBlocker(
            String reason,
            BigInteger namespace,
            BigInteger incarnation,
            BigInteger configurationEpoch,
            int nodeId,
            String storageIncarnation) {}

    public record Group(
            BigInteger namespace,
            BigInteger createdRevision,
            long view,
            BigInteger commit,
            BigInteger age,
            boolean stale,
            Optional<Movement> movement,
            Optional<GroupActivation> activation) {}

    public record GroupActivation(BigInteger barrierOp, boolean crossed) {}

    public record Movement(
            String phase,
            BigInteger operationId,
            BigInteger targetEpoch,
            List<Integer> targetNodes,
            Optional<Integer> primaryNode,
            BigInteger cutOp,
            BigInteger confirmOp,
            int witnessesNeeded,
            List<Integer> witnessesPresent,
            List<Integer> missingNodes,
            List<Integer> releasedNodes,
            Optional<StoreBlocker> storeBlocker) {}

    public record StoreBlocker(int node, String reason, Optional<BigInteger> startOffset) {
        @JsonCreator
        public static StoreBlocker read(@JsonProperty("node") int node, @JsonProperty("reason") JsonNode reason) {
            if (reason.isString() && reason.asString().equals("unverified_root")) {
                return new StoreBlocker(node, "unverified_root", Optional.empty());
            }
            JsonNode offset = reason.path("unreadable_segment").path("start_offset");
            if (!offset.isIntegralNumber()) {
                throw new IggyMalformedResponseException("Invalid partition store blocker");
            }
            return new StoreBlocker(node, "unreadable_segment", Optional.of(offset.bigIntegerValue()));
        }

        @JsonValue
        public Map<String, Object> json() {
            return Map.of(
                    "node",
                    node,
                    "reason",
                    startOffset.isPresent()
                            ? Map.of(reason, Map.of("start_offset", startOffset.orElseThrow()))
                            : reason);
        }
    }
}
