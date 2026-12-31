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
import com.fasterxml.jackson.annotation.JsonEnumDefaultValue;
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

/** createdAt and expiresAt are microseconds since the Unix epoch. */
public record ClusterOperation(
        BigInteger operationId,
        ClusterRequestId requestId,
        Kind kind,
        State state,
        BigInteger revision,
        int nodeId,
        BigInteger createdAt,
        BigInteger expiresAt,
        BigInteger updatedOp,
        String boundIncarnation,
        Blocker blocker,
        ClusterObservation observation,
        Optional<Placement> placement,
        Optional<Metadata> metadata,
        Optional<Activation> activation,
        Page<Group> groups) {

    public record Placement(
            PlacementPhase phase,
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
            List<Choice> choices,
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
            GroupMovePhase phase,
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
            ActivationReason reason,
            BigInteger namespace,
            BigInteger incarnation,
            BigInteger configurationEpoch,
            int nodeId,
            String storageIncarnation) {}

    /** age is a duration in microseconds. */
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
            GroupMovePhase phase,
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

    public record StoreBlocker(int node, StoreReason reason, Optional<BigInteger> startOffset) {
        @JsonCreator
        public static StoreBlocker read(@JsonProperty("node") int node, @JsonProperty("reason") JsonNode reason) {
            if (reason.isString() && reason.asString().equals("unverified_root")) {
                return new StoreBlocker(node, StoreReason.UNVERIFIED_ROOT, Optional.empty());
            }
            JsonNode offset = reason.path("unreadable_segment").path("start_offset");
            if (!offset.isIntegralNumber()) {
                throw new IggyMalformedResponseException("Invalid partition store blocker");
            }
            return new StoreBlocker(node, StoreReason.UNREADABLE_SEGMENT, Optional.of(offset.bigIntegerValue()));
        }

        @JsonValue
        public Map<String, Object> json() {
            return Map.of(
                    "node",
                    node,
                    "reason",
                    startOffset.isPresent()
                            ? Map.of("unreadable_segment", Map.of("start_offset", startOffset.orElseThrow()))
                            : reason);
        }
    }

    public enum Choice {
        @JsonProperty("cancel")
        CANCEL,
        @JsonProperty("wait")
        WAIT,
        @JsonProperty("add_node")
        ADD_NODE,
        @JsonProperty("restore_node")
        RESTORE_NODE
    }

    public enum GroupMovePhase {
        @JsonProperty("planned")
        PLANNED,
        @JsonProperty("staging")
        STAGING,
        @JsonProperty("cut_committed")
        CUT_COMMITTED,
        @JsonProperty("confirmed")
        CONFIRMED,
        @JsonProperty("completed")
        COMPLETED,
        @JsonProperty("abandoned")
        ABANDONED
    }

    public enum Kind {
        @JsonProperty("admission")
        ADMISSION,
        @JsonProperty("partition_move")
        PARTITION_MOVE,
        @JsonProperty("evacuation")
        EVACUATION,
        @JsonProperty("redistribution")
        REDISTRIBUTION,
        @JsonProperty("replacement")
        REPLACEMENT,
        @JsonProperty("maintenance")
        MAINTENANCE,
        @JsonProperty("metadata_membership")
        METADATA_MEMBERSHIP,
        @JsonProperty("release_activation")
        RELEASE_ACTIVATION,
        // HTTP has no protocol negotiation, so it reports kinds this SDK does not define.
        @JsonEnumDefaultValue
        @JsonProperty("unknown")
        UNKNOWN
    }

    public enum State {
        @JsonProperty("pending")
        PENDING,
        @JsonProperty("bound")
        BOUND,
        @JsonProperty("cancelled")
        CANCELLED,
        @JsonProperty("expired")
        EXPIRED,
        @JsonProperty("in_progress")
        IN_PROGRESS,
        @JsonProperty("completed")
        COMPLETED,
        @JsonProperty("abandoned")
        ABANDONED
    }

    public enum Blocker {
        @JsonProperty("none")
        NONE,
        @JsonProperty("awaiting_joiner")
        AWAITING_JOINER,
        @JsonProperty("expired")
        EXPIRED,
        @JsonProperty("no_eligible_destination")
        NO_ELIGIBLE_DESTINATION,
        @JsonProperty("failure_budget")
        FAILURE_BUDGET,
        @JsonProperty("group_busy")
        GROUP_BUSY,
        @JsonProperty("awaiting_metadata_membership")
        AWAITING_METADATA_MEMBERSHIP,
        @JsonProperty("awaiting_moves")
        AWAITING_MOVES,
        @JsonProperty("storage_unknown")
        STORAGE_UNKNOWN,
        @JsonProperty("history_full")
        HISTORY_FULL,
        @JsonProperty("primary_duties")
        PRIMARY_DUTIES,
        @JsonProperty("unavailable_voter")
        UNAVAILABLE_VOTER,
        @JsonProperty("rack_loss")
        RACK_LOSS,
        @JsonProperty("unique_repair_source")
        UNIQUE_REPAIR_SOURCE,
        @JsonProperty("store_duty")
        STORE_DUTY,
        @JsonProperty("configuration_epoch_exhausted")
        CONFIGURATION_EPOCH_EXHAUSTED
    }

    public enum PlacementPhase {
        @JsonProperty("awaiting_metadata_membership")
        AWAITING_METADATA_MEMBERSHIP,
        @JsonProperty("moving")
        MOVING,
        @JsonProperty("completed")
        COMPLETED,
        @JsonProperty("cancelled")
        CANCELLED,
        @JsonProperty("maintaining")
        MAINTAINING
    }

    public enum ActivationReason {
        @JsonProperty("readiness")
        READINESS,
        @JsonProperty("durable_crossing")
        DURABLE_CROSSING
    }

    public enum StoreReason {
        @JsonProperty("unverified_root")
        UNVERIFIED_ROOT,
        @JsonProperty("unreadable_segment")
        UNREADABLE_SEGMENT
    }
}
