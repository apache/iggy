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

package org.apache.iggy.connector.flink.source;

import java.io.Serializable;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Checkpointed state of the split enumerator.
 *
 * <p>The pending splits wait for a reader. The assigned splits belong to readers, which checkpoint their offsets
 * themselves; the enumerator keeps them so that it does not create them again. The retired splits belonged to a
 * shadow topic that is gone: a reader that still holds one drops it.
 */
public class IggySourceEnumeratorState implements Serializable {

    private static final long serialVersionUID = 3L;

    private final List<IggySourceSplit> pendingSplits;
    private final List<IggySourceSplit> assignedSplits;
    private final Set<String> retiredSplitIds;

    /**
     * Creates a new enumerator state.
     *
     * @param pendingSplits the splits that wait for a reader
     * @param assignedSplits the splits that have been assigned to readers
     */
    public IggySourceEnumeratorState(
            Collection<IggySourceSplit> pendingSplits, Collection<IggySourceSplit> assignedSplits) {
        this(pendingSplits, assignedSplits, Set.of());
    }

    /**
     * Creates a new enumerator state.
     *
     * @param pendingSplits the splits that wait for a reader
     * @param assignedSplits the splits that have been assigned to readers
     * @param retiredSplitIds the IDs of the splits of shadow topics that are gone
     */
    public IggySourceEnumeratorState(
            Collection<IggySourceSplit> pendingSplits,
            Collection<IggySourceSplit> assignedSplits,
            Collection<String> retiredSplitIds) {
        this.pendingSplits = List.copyOf(pendingSplits);
        this.assignedSplits = List.copyOf(assignedSplits);
        this.retiredSplitIds = Collections.unmodifiableSet(new LinkedHashSet<>(retiredSplitIds));
    }

    /**
     * Creates an empty initial state.
     *
     * @return empty enumerator state
     */
    public static IggySourceEnumeratorState empty() {
        return new IggySourceEnumeratorState(Collections.emptyList(), Collections.emptyList());
    }

    public List<IggySourceSplit> getPendingSplits() {
        return pendingSplits;
    }

    public List<IggySourceSplit> getAssignedSplits() {
        return assignedSplits;
    }

    public Set<String> getRetiredSplitIds() {
        return retiredSplitIds;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        IggySourceEnumeratorState that = (IggySourceEnumeratorState) o;
        return Objects.equals(pendingSplits, that.pendingSplits)
                && Objects.equals(assignedSplits, that.assignedSplits)
                && Objects.equals(retiredSplitIds, that.retiredSplitIds);
    }

    @Override
    public int hashCode() {
        return Objects.hash(pendingSplits, assignedSplits, retiredSplitIds);
    }

    @Override
    public String toString() {
        return "IggySourceEnumeratorState{"
                + "pendingSplits=" + pendingSplits.size()
                + ", assignedSplits=" + assignedSplits.size()
                + ", retiredSplitIds=" + retiredSplitIds.size()
                + '}';
    }
}
