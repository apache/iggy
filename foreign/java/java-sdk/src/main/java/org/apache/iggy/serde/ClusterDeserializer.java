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
import io.netty.buffer.ByteBufUtil;
import org.apache.iggy.cluster.ClusterId;
import org.apache.iggy.cluster.ClusterMembers;
import org.apache.iggy.cluster.ClusterMutation;
import org.apache.iggy.cluster.ClusterNodeEndpoint;
import org.apache.iggy.cluster.ClusterObservation;
import org.apache.iggy.cluster.ClusterOperation;
import org.apache.iggy.cluster.ClusterRequestId;
import org.apache.iggy.exception.IggyMalformedResponseException;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

public final class ClusterDeserializer {
    private static final BigInteger NO_ANSWER = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
    private static final int ROUTES_BY_EPOCH = 1 << 30;
    private static final int PLACEMENT_PROTOCOL = 12 << 10 | 4;
    private static final int ACTIVATION_PROTOCOL = 12 << 10 | 5;
    private static final ClusterOperation.Choice[] CHOICES = {
        ClusterOperation.Choice.CANCEL,
        ClusterOperation.Choice.WAIT,
        ClusterOperation.Choice.ADD_NODE,
        ClusterOperation.Choice.RESTORE_NODE
    };
    private static final ClusterOperation.GroupMovePhase[] PHASES = {
        null,
        ClusterOperation.GroupMovePhase.PLANNED,
        ClusterOperation.GroupMovePhase.STAGING,
        ClusterOperation.GroupMovePhase.CUT_COMMITTED,
        ClusterOperation.GroupMovePhase.CONFIRMED,
        ClusterOperation.GroupMovePhase.COMPLETED,
        ClusterOperation.GroupMovePhase.ABANDONED
    };
    private static final ClusterOperation.Kind[] KINDS = {
        null,
        ClusterOperation.Kind.ADMISSION,
        null,
        null,
        null,
        null,
        null,
        null,
        ClusterOperation.Kind.PARTITION_MOVE,
        ClusterOperation.Kind.EVACUATION,
        ClusterOperation.Kind.REDISTRIBUTION,
        ClusterOperation.Kind.REPLACEMENT,
        ClusterOperation.Kind.MAINTENANCE,
        null,
        null,
        null,
        ClusterOperation.Kind.METADATA_MEMBERSHIP,
        null,
        ClusterOperation.Kind.RELEASE_ACTIVATION
    };
    private static final ClusterOperation.State[] STATES = {
        null,
        ClusterOperation.State.PENDING,
        ClusterOperation.State.BOUND,
        ClusterOperation.State.CANCELLED,
        ClusterOperation.State.EXPIRED,
        null,
        null,
        null,
        ClusterOperation.State.IN_PROGRESS,
        ClusterOperation.State.COMPLETED,
        ClusterOperation.State.ABANDONED
    };
    private static final ClusterOperation.Blocker[] BLOCKERS = {
        ClusterOperation.Blocker.NONE,
        ClusterOperation.Blocker.AWAITING_JOINER,
        ClusterOperation.Blocker.EXPIRED,
        null,
        null,
        null,
        null,
        null,
        ClusterOperation.Blocker.NO_ELIGIBLE_DESTINATION,
        ClusterOperation.Blocker.FAILURE_BUDGET,
        ClusterOperation.Blocker.GROUP_BUSY,
        ClusterOperation.Blocker.AWAITING_METADATA_MEMBERSHIP,
        ClusterOperation.Blocker.AWAITING_MOVES,
        ClusterOperation.Blocker.STORAGE_UNKNOWN,
        ClusterOperation.Blocker.HISTORY_FULL,
        ClusterOperation.Blocker.PRIMARY_DUTIES,
        ClusterOperation.Blocker.UNAVAILABLE_VOTER,
        ClusterOperation.Blocker.RACK_LOSS,
        ClusterOperation.Blocker.UNIQUE_REPAIR_SOURCE,
        ClusterOperation.Blocker.STORE_DUTY,
        ClusterOperation.Blocker.CONFIGURATION_EPOCH_EXHAUSTED
    };

    private static final ClusterMembers.Intent[] INTENTS = {
        null, ClusterMembers.Intent.VOTER, ClusterMembers.Intent.LEARNER
    };
    private static final ClusterMembers.CommittedRole[] ROLES = {
        ClusterMembers.CommittedRole.NONE, ClusterMembers.CommittedRole.VOTER, ClusterMembers.CommittedRole.LEARNER
    };
    private static final ClusterMembers.Reachability[] REACHABILITY = {
        ClusterMembers.Reachability.UNKNOWN,
        ClusterMembers.Reachability.REACHABLE,
        ClusterMembers.Reachability.UNREACHABLE
    };
    private static final ClusterObservation.Role[] OBSERVERS = {
        ClusterObservation.Role.UNKNOWN,
        ClusterObservation.Role.PRIMARY,
        ClusterObservation.Role.BACKUP,
        ClusterObservation.Role.LEARNER
    };
    private static final ClusterOperation.PlacementPhase[] PLACEMENT_PHASES = {
        null,
        ClusterOperation.PlacementPhase.AWAITING_METADATA_MEMBERSHIP,
        ClusterOperation.PlacementPhase.MOVING,
        ClusterOperation.PlacementPhase.COMPLETED,
        ClusterOperation.PlacementPhase.CANCELLED,
        ClusterOperation.PlacementPhase.MAINTAINING
    };
    private static final ClusterOperation.ActivationReason[] ACTIVATION_REASONS = {
        null, ClusterOperation.ActivationReason.READINESS, ClusterOperation.ActivationReason.DURABLE_CROSSING
    };
    private static final ClusterOperation.StoreReason[] STORE_REASONS = {
        null, ClusterOperation.StoreReason.UNVERIFIED_ROOT, ClusterOperation.StoreReason.UNREADABLE_SEGMENT
    };
    private final ByteBuf data;

    private ClusterDeserializer(ByteBuf data) {
        this.data = data;
    }

    public static ClusterMembers members(ByteBuf data) {
        return new ClusterDeserializer(data).readMembers();
    }

    public static ClusterOperation operation(ByteBuf data, int version) {
        return new ClusterDeserializer(data).readOperation(version & ~ROUTES_BY_EPOCH);
    }

    public static ClusterMutation mutation(ByteBuf data) {
        ClusterDeserializer reader = new ClusterDeserializer(data);
        check(data.readableBytes() == 18);
        return new ClusterMutation(reader.u64(), reader.u64(), reader.node(), reader.flag());
    }

    private ClusterMembers readMembers() {
        check(data.readableBytes() >= 54);
        ClusterId clusterId = new ClusterId(u128());
        BigInteger revision = u64();
        var observation = observation();
        var active = Optional.of(u64()).filter(value -> value.signum() != 0);
        return new ClusterMembers(
                clusterId, revision, observation, active, BytesDeserializer.readPage(data, ignored -> member()));
    }

    private ClusterMembers.Member member() {
        int nodeId = node();
        var endpoint = new ClusterNodeEndpoint(
                name(),
                name(),
                data.readUnsignedShortLE(),
                data.readUnsignedShortLE(),
                data.readUnsignedShortLE(),
                data.readUnsignedShortLE(),
                data.readUnsignedShortLE());
        Optional<String> rack = optionalName();
        var intent = tag(INTENTS);
        var role = tag(ROLES);
        String storage = storage();
        var observed = new ClusterMembers.Observation(
                tag(REACHABILITY), flag(), Optional.of(u64()).filter(age -> !age.equals(NO_ANSWER)));
        return new ClusterMembers.Member(nodeId, endpoint, rack, intent, role, storage, observed);
    }

    private ClusterObservation observation() {
        return new ClusterObservation(data.readUnsignedIntLE(), u64(), node(), tag(OBSERVERS), u64());
    }

    private ClusterOperation readOperation(int protocol) {
        try {
            BigInteger operationId = u64();
            ClusterRequestId requestId = new ClusterRequestId(u128());
            var kind = tag(KINDS);
            var state = tag(STATES);
            var revision = u64();
            int nodeId = node();
            var createdAt = u64();
            var expiresAt = u64();
            var updatedOp = u64();
            var boundIncarnation = storage();
            var blocker = tag(BLOCKERS);
            var observation = observation();
            boolean extended = protocol >= PLACEMENT_PROTOCOL;
            boolean activating = kind == ClusterOperation.Kind.RELEASE_ACTIVATION;
            if (!extended) {
                check(kind == ClusterOperation.Kind.ADMISSION
                        && List.of(
                                        ClusterOperation.State.PENDING,
                                        ClusterOperation.State.BOUND,
                                        ClusterOperation.State.CANCELLED,
                                        ClusterOperation.State.EXPIRED)
                                .contains(state)
                        && List.of(
                                        ClusterOperation.Blocker.NONE,
                                        ClusterOperation.Blocker.AWAITING_JOINER,
                                        ClusterOperation.Blocker.EXPIRED)
                                .contains(blocker));
            }
            check(!activating || protocol >= ACTIVATION_PROTOCOL);
            return new ClusterOperation(
                    operationId,
                    requestId,
                    kind,
                    state,
                    revision,
                    nodeId,
                    createdAt,
                    expiresAt,
                    updatedOp,
                    boundIncarnation,
                    blocker,
                    observation,
                    optional(extended && flag(), this::placement),
                    optional(extended && flag(), this::metadata),
                    optional(activating, this::activation),
                    BytesDeserializer.readPage(data, ignored -> group(extended, activating)));
        } catch (IndexOutOfBoundsException error) {
            throw new IggyMalformedResponseException("Truncated cluster operation response", error);
        }
    }

    private ClusterOperation.Placement placement() {
        return new ClusterOperation.Placement(
                tag(PLACEMENT_PHASES),
                u64(),
                nodes(),
                nodes(),
                u64(),
                data.readUnsignedIntLE(),
                u64(),
                u64(),
                u64(),
                u64(),
                blockedGroup(),
                optionalNode(),
                choices(),
                flag(),
                stop());
    }

    private Optional<BigInteger> blockedGroup() {
        boolean present = flag();
        BigInteger group = u64();
        return present ? Optional.of(group) : Optional.empty();
    }

    private List<ClusterOperation.Choice> choices() {
        int flags = data.readUnsignedByte();
        check((flags >>> CHOICES.length) == 0);
        List<ClusterOperation.Choice> choices = new ArrayList<>();
        for (int bit = 0; bit < CHOICES.length; bit++) {
            if ((flags & (1 << bit)) != 0) {
                choices.add(CHOICES[bit]);
            }
        }
        return List.copyOf(choices);
    }

    private Optional<ClusterOperation.Stop> stop() {
        int kind = data.readUnsignedByte();
        Optional<Integer> node = optionalNode();
        boolean safe = flag();
        String disk = storage();
        long primaries = data.readUnsignedIntLE();
        BigInteger decidedOp = u64();
        if (kind == 0) {
            return Optional.empty();
        }
        check(node.isPresent() && (kind == 1 || kind == 2));
        return Optional.of(
                kind == 1
                        ? new ClusterOperation.Removed(node.orElseThrow(), disk, decidedOp)
                        : new ClusterOperation.Assessed(node.orElseThrow(), safe, primaries, decidedOp));
    }

    private ClusterOperation.Metadata metadata() {
        var phase = tag(PHASES);
        return new ClusterOperation.Metadata(phase, u64(), nodes(), nodes(), node(), nodes(), u64(), u64());
    }

    private ClusterOperation.Activation activation() {
        var activation = new ClusterOperation.Activation(
                data.readUnsignedIntLE(),
                data.readUnsignedIntLE(),
                u64(),
                u64(),
                u64(),
                u64(),
                u64(),
                u64(),
                u64(),
                u64(),
                optional(flag(), this::activationBlocker));
        check(activation.sourceLevel() > 0 && activation.targetLevel() > activation.sourceLevel());
        check(activation.groupsTotal().signum() > 0
                && activation.groupsCrossed().compareTo(activation.groupsTotal()) <= 0);
        check(activation.blocker().isEmpty() || !activation.groupsTotal().equals(activation.groupsCrossed()));
        return activation;
    }

    private ClusterOperation.ActivationBlocker activationBlocker() {
        var blocker =
                new ClusterOperation.ActivationBlocker(tag(ACTIVATION_REASONS), u64(), u64(), u64(), node(), storage());
        check(!blocker.storageIncarnation().equals("0".repeat(32)));
        return blocker;
    }

    private ClusterOperation.Group group(boolean extended, boolean activating) {
        return new ClusterOperation.Group(
                u64(),
                u64(),
                data.readUnsignedIntLE(),
                u64(),
                u64(),
                flag(),
                extended ? movement() : Optional.empty(),
                optional(activating, this::groupActivation));
    }

    private ClusterOperation.GroupActivation groupActivation() {
        BigInteger barrier = u64();
        boolean crossed = flag();
        check(!crossed || barrier.signum() != 0);
        return new ClusterOperation.GroupActivation(barrier, crossed);
    }

    private Optional<ClusterOperation.Movement> movement() {
        var phase = optionalTag(PHASES);
        var operation = u64();
        var targetEpoch = u64();
        var target = nodes();
        var primary = optionalNode();
        var cutOp = u64();
        var confirmOp = u64();
        int witnessesNeeded = data.readUnsignedByte();
        var witnessesPresent = nodes();
        var missingNodes = nodes();
        var releasedNodes = nodes();
        var blocker = storeBlocker();
        return phase.map(value -> new ClusterOperation.Movement(
                value,
                operation,
                targetEpoch,
                target,
                primary,
                cutOp,
                confirmOp,
                witnessesNeeded,
                witnessesPresent,
                missingNodes,
                releasedNodes,
                blocker));
    }

    private Optional<ClusterOperation.StoreBlocker> storeBlocker() {
        var node = optionalNode();
        var reason = optionalTag(STORE_REASONS);
        var offset = u64();
        boolean segment = reason.orElse(null) == ClusterOperation.StoreReason.UNREADABLE_SEGMENT;
        check(segment || offset.signum() == 0);
        check(node.isPresent() == reason.isPresent());
        return reason.map(kind -> new ClusterOperation.StoreBlocker(
                node.orElseThrow(), kind, segment ? Optional.of(offset) : Optional.empty()));
    }

    private static <T> Optional<T> optional(boolean present, Supplier<T> read) {
        return present ? Optional.of(read.get()) : Optional.empty();
    }

    private BigInteger u64() {
        return BytesDeserializer.readU64AsBigInteger(data);
    }

    private BigInteger u128() {
        return u64().or(u64().shiftLeft(64));
    }

    private String storage() {
        return "%032x".formatted(u128());
    }

    private String name() {
        return optionalName().orElseThrow(() -> new IggyMalformedResponseException("Missing cluster endpoint name"));
    }

    private Optional<String> optionalName() {
        int length = data.readUnsignedByte();
        if (length == 0) {
            return Optional.empty();
        }
        check(ByteBufUtil.isText(data, data.readerIndex(), length, StandardCharsets.UTF_8));
        return Optional.of(data.readCharSequence(length, StandardCharsets.UTF_8).toString());
    }

    private List<Integer> nodes() {
        int mask = data.readIntLE();
        List<Integer> nodes = new ArrayList<>(Integer.bitCount(mask));
        while (mask != 0) {
            nodes.add(Integer.numberOfTrailingZeros(mask));
            mask &= mask - 1;
        }
        return List.copyOf(nodes);
    }

    private Optional<Integer> optionalNode() {
        int slot = data.readUnsignedByte();
        if (slot == 255) {
            return Optional.empty();
        }
        check(slot < 32);
        return Optional.of(slot);
    }

    private int node() {
        return optionalNode().orElseThrow(() -> new IggyMalformedResponseException("Missing cluster node id"));
    }

    private boolean flag() {
        int value = data.readUnsignedByte();
        check(value <= 1);
        return value != 0;
    }

    private <T> Optional<T> optionalTag(T[] values) {
        int value = data.readUnsignedByte();
        return value == 0 ? Optional.empty() : Optional.of(tag(values, value));
    }

    private <T> T tag(T[] values) {
        return tag(values, data.readUnsignedByte());
    }

    private static <T> T tag(T[] values, int value) {
        check(value < values.length && values[value] != null);
        return values[value];
    }

    private static void check(boolean valid) {
        if (!valid) {
            throw new IggyMalformedResponseException("Invalid cluster response");
        }
    }
}
