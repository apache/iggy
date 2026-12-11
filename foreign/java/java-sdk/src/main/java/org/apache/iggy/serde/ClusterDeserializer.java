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
import org.apache.iggy.cluster.ClusterMembers;
import org.apache.iggy.cluster.ClusterMutation;
import org.apache.iggy.cluster.ClusterNodeEndpoint;
import org.apache.iggy.cluster.ClusterObservation;
import org.apache.iggy.cluster.ClusterOperation;
import org.apache.iggy.cluster.ClusterRequestId;
import org.apache.iggy.cluster.ClusterUid;
import org.apache.iggy.exception.IggyMalformedResponseException;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

public final class ClusterDeserializer {
    private static final BigInteger NO_ANSWER = BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE);
    private static final int PLACEMENT_PROTOCOL = 12 << 10 | 4;
    private static final int ACTIVATION_PROTOCOL = 12 << 10 | 5;
    private static final String[] CHOICES = {"cancel", "wait", "add_node", "restore_node"};
    private static final String[] PHASES = {
        "none", "planned", "staging", "cut_committed", "confirmed", "completed", "abandoned"
    };
    private static final String[] KINDS = {
        null,
        "admission",
        null,
        null,
        null,
        null,
        null,
        null,
        "partition_move",
        "evacuation",
        "redistribution",
        "replacement",
        "maintenance",
        null,
        null,
        null,
        "metadata_membership",
        null,
        "release_activation"
    };
    private static final String[] STATES = {
        null, "pending", "bound", "cancelled", "expired", null, null, null, "in_progress", "completed", "abandoned"
    };
    private static final String[] BLOCKERS = {
        "none",
        "awaiting_joiner",
        "expired",
        null,
        null,
        null,
        null,
        null,
        "no_eligible_destination",
        "failure_budget",
        "group_busy",
        "awaiting_metadata_membership",
        "awaiting_moves",
        "storage_unknown",
        "history_full",
        "primary_duties",
        "unavailable_voter",
        "rack_loss",
        "unique_repair_source",
        "store_duty",
        "configuration_epoch_exhausted"
    };

    private final ByteBuf data;

    private ClusterDeserializer(ByteBuf data) {
        this.data = data;
    }

    public static ClusterMembers members(ByteBuf data) {
        return new ClusterDeserializer(data).readMembers();
    }

    public static ClusterOperation operation(ByteBuf data, int version) {
        return new ClusterDeserializer(data).readOperation(version & ~(1 << 30));
    }

    public static ClusterMutation mutation(ByteBuf data) {
        ClusterDeserializer reader = new ClusterDeserializer(data);
        check(data.readableBytes() == 18);
        return new ClusterMutation(reader.u64(), reader.u64(), reader.node(), reader.flag());
    }

    private ClusterMembers readMembers() {
        check(data.readableBytes() >= 54);
        ClusterUid clusterId = new ClusterUid(u128());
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
        String intent = tag(null, "voter", "learner");
        String role = tag("none", "voter", "learner");
        String storage = storage();
        var observed = new ClusterMembers.Observation(
                tag("unknown", "reachable", "unreachable"),
                flag(),
                Optional.of(u64()).filter(age -> !age.equals(NO_ANSWER)));
        return new ClusterMembers.Member(nodeId, endpoint, rack, intent, role, storage, observed);
    }

    private ClusterObservation observation() {
        return new ClusterObservation(
                data.readUnsignedIntLE(), u64(), node(), tag("unknown", "primary", "backup", "learner"), u64());
    }

    private ClusterOperation readOperation(int protocol) {
        try {
            BigInteger operationId = u64();
            ClusterRequestId requestId = new ClusterRequestId(u128());
            String kind = tag(KINDS);
            String state = tag(STATES);
            var revision = u64();
            int nodeId = node();
            var createdAt = u64();
            var expiresAt = u64();
            var updatedOp = u64();
            var boundIncarnation = storage();
            String blocker = tag(BLOCKERS);
            var observation = observation();
            boolean extended = protocol >= PLACEMENT_PROTOCOL;
            boolean activating = "release_activation".equals(kind);
            if (!extended) {
                check("admission".equals(kind)
                        && List.of("pending", "bound", "cancelled", "expired").contains(state)
                        && List.of("none", "awaiting_joiner", "expired").contains(blocker));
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
                tag(null, "awaiting_metadata_membership", "moving", "completed", "cancelled", "maintaining"),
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

    private List<String> choices() {
        int flags = data.readUnsignedByte();
        check((flags >>> CHOICES.length) == 0);
        List<String> choices = new ArrayList<>();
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
        String phase = tag(PHASES);
        check(!"none".equals(phase));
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
        var blocker = new ClusterOperation.ActivationBlocker(
                tag(null, "readiness", "durable_crossing"), u64(), u64(), u64(), node(), storage());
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
        String phase = tag(PHASES);
        var movement = new ClusterOperation.Movement(
                phase,
                u64(),
                u64(),
                nodes(),
                optionalNode(),
                u64(),
                u64(),
                data.readUnsignedByte(),
                nodes(),
                nodes(),
                nodes(),
                storeBlocker());
        return "none".equals(phase) ? Optional.empty() : Optional.of(movement);
    }

    private Optional<ClusterOperation.StoreBlocker> storeBlocker() {
        var node = optionalNode();
        String reason = tag("none", "unverified_root", "unreadable_segment");
        var offset = u64();
        boolean segment = "unreadable_segment".equals(reason);
        check(segment || offset.signum() == 0);
        check(node.isEmpty() == "none".equals(reason));
        return node.map(slot ->
                new ClusterOperation.StoreBlocker(slot, reason, segment ? Optional.of(offset) : Optional.empty()));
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

    private String tag(String... values) {
        int value = data.readUnsignedByte();
        check(value < values.length && values[value] != null);
        return values[value];
    }

    private static void check(boolean valid) {
        if (!valid) {
            throw new IggyMalformedResponseException("Invalid cluster response");
        }
    }
}
