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

package org.apache.iggy.client.async.reader;

import org.apache.iggy.message.Checkpoint;
import org.apache.iggy.message.PolledMessages;
import org.apache.iggy.message.PollingStrategy;
import org.apache.iggy.partition.PartitionContext;

import java.math.BigInteger;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.CompletableFuture;

/**
 * The state of one partition of a {@link PartitionReader}. Only that reader reads and writes it, on its loop, so the
 * fields need no accessors.
 */
@SuppressWarnings("checkstyle:VisibilityModifier")
final class Partition {
    final long id;
    long generation;
    long assignmentEpoch;
    PollingStrategy position;
    // The position came from a read, so it carries the history of the partition.
    boolean fromRead;
    boolean inFlight;
    // The read in flight holds quiet partitions, so it may wait.
    boolean parked;
    long retryAt;
    // The read turn that last returned messages of the partition.
    long servedAt;
    // The last read ended before the head of the partition.
    boolean backlogged;
    int lastingRefusals;
    int signInRefusals;
    ReadException signInError;
    ReadException stopped;
    PartitionContext context = PartitionContext.EMPTY;
    final PartitionOwners owners = new PartitionOwners();
    // The last offset that a read of the current generation returned.
    BigInteger received;
    BigInteger baseline;
    BigInteger firstDelivered;
    Checkpoint delivered;
    BigInteger committed;
    // Under OnRead, the start of the messages that a lost read stored, and the batch read after them.
    BigInteger gapFrom;
    BigInteger gapEnd;
    PolledMessages held;
    // Under OnRead, the start of what the server stored without handing it over, see PartitionReader.lose().
    PartitionReader.Lost lost;
    // Under OnRead, a start other than Next that waits for the lookup of the stored offset, see
    // PartitionReader.resolveStart().
    boolean startUnresolved;
    // Under OnRead, the lookup of the start found no stored offset. Until a batch arrives, the close moves back only
    // what the reads stored, see PartitionReader.rewind().
    boolean startFoundNoOffset;
    // Under OnRead, after a seek write with an unknown outcome, the offset after the one that the server held before
    // it, or 0 for none. Until a batch arrives, the close restores that, see PartitionReader.abandonUnknown().
    BigInteger restorePoint;
    // Under OnRead, the seeks that did not end, in call order. The first one runs once no read of the partition is in
    // flight, and the partition starts no read until the last one ends.
    final Deque<PartitionReader.Seek> seeks = new ArrayDeque<>();
    // The writes of the first seek and its move, in flight. The next seek and the close wait for them.
    CompletableFuture<Void> seeking;
    // The offset store or commit in flight on this partition. Later commits and auto stores serialize behind it.
    CompletableFuture<Void> storing;
    boolean drainScheduled;
    final Deque<PartitionOffsetStore.PendingCommit> pendingCommits = new ArrayDeque<>();
    PartitionOffsetStore.PendingAutoStore pendingAutoStore;
    // The server refused a read with NotPrimary, so the partition reads nothing until the next lookup of the groups
    // ends.
    boolean misrouted;
    // Under Manual and Auto, the membership was lost, and another member can own the partition. It reads and hands
    // over nothing until a sync grants it again.
    boolean ungranted;
    // The generation of the last recorded delivery. The first delivery of a later one starts the delivered, committed
    // and counted positions again. Until then a checkpoint delivered before a lost membership still commits.
    long deliveredGeneration;
    Checkpoint counted;
    // The last offset delivered before the membership was lost. No owner can store up to it after the partition left.
    BigInteger deliveredAtLoss;
    long sinceStore;

    Partition(long id) {
        this.id = id;
    }

    void resetRefusals() {
        lastingRefusals = 0;
        signInRefusals = 0;
    }

    boolean isAtOrBelowCommitted(BigInteger offset) {
        return committed != null && offset.compareTo(committed) <= 0;
    }

    boolean hasPendingStore() {
        return counted != null && !isAtOrBelowCommitted(counted.offset());
    }

    void recordStored(Checkpoint checkpoint, long expectedGeneration) {
        if (generation != expectedGeneration) {
            return;
        }
        if (committed == null || checkpoint.offset().compareTo(committed) > 0) {
            committed = checkpoint.offset();
        }
        if (counted != null && counted.offset().compareTo(committed) <= 0) {
            counted = null;
        }
    }

    /** Whether this reader delivered {@code checkpoint} in the current generation of the partition. */
    boolean delivered(Checkpoint checkpoint) {
        return delivered != null
                && firstDelivered != null
                && owners.named(checkpoint.context())
                && checkpoint.offset().compareTo(firstDelivered) >= 0
                && checkpoint.offset().compareTo(delivered.offset()) <= 0;
    }

    /**
     * After a lost membership under {@code Manual} and {@code Auto}, reads and hands over nothing until a sync grants
     * the partition again. It then reads from the stored offset, and its next delivery starts again.
     */
    void awaitGrant() {
        ungranted = true;
        position = PollingStrategy.next();
        fromRead = false;
        stopped = null;
        received = null;
    }

    /**
     * Records a delivery from {@code first} to {@code last} that {@code readGeneration} of the partition read. The first
     * delivery of a generation starts the positions again, and one of an earlier generation than the last changes
     * nothing.
     */
    void deliver(BigInteger first, Checkpoint last, long readGeneration) {
        if (readGeneration < deliveredGeneration) {
            return;
        }
        if (readGeneration > deliveredGeneration) {
            deliveredGeneration = readGeneration;
            firstDelivered = null;
            delivered = null;
            committed = null;
            counted = null;
            deliveredAtLoss = null;
            sinceStore = 0;
        }
        if (firstDelivered == null || first.compareTo(firstDelivered) < 0) {
            firstDelivered = first;
        }
        if (delivered == null || last.offset().compareTo(delivered.offset()) > 0) {
            delivered = last;
        }
        if (readGeneration < generation) {
            // The membership was lost before this record.
            if (deliveredAtLoss == null || delivered.offset().compareTo(deliveredAtLoss) > 0) {
                deliveredAtLoss = delivered.offset();
            }
        }
    }
}
