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

import org.apache.flink.api.connector.source.SourceEvent;

import java.util.Objects;
import java.util.Set;

/**
 * Tells the readers to stop reading the splits of a shadow topic that is gone, such as the shadow of a retired origin.
 * A reader that does not hold a split ignores its ID.
 */
public final class IggySplitsRetiredEvent implements SourceEvent {

    private static final long serialVersionUID = 1L;

    private final Set<String> splitIds;

    public IggySplitsRetiredEvent(Set<String> splitIds) {
        this.splitIds = Set.copyOf(splitIds);
    }

    public Set<String> getSplitIds() {
        return splitIds;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof IggySplitsRetiredEvent other && splitIds.equals(other.splitIds);
    }

    @Override
    public int hashCode() {
        return Objects.hash(splitIds);
    }

    @Override
    public String toString() {
        return "IggySplitsRetiredEvent{splitIds=" + splitIds + '}';
    }
}
