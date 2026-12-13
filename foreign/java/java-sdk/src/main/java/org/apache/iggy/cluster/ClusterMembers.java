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

import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.iggy.system.Page;

import java.math.BigInteger;
import java.util.Optional;

public record ClusterMembers(
        ClusterId clusterId,
        BigInteger revision,
        ClusterObservation observation,
        Optional<BigInteger> activeOperation,
        Page<Member> members) {
    public record Member(
            int nodeId,
            ClusterNodeEndpoint endpoint,
            Optional<String> rack,
            Intent intent,
            CommittedRole committedRole,
            String storageIncarnation,
            Observation observation) {}

    /** answerAge is a duration in microseconds when present. */
    public record Observation(Reachability reachability, boolean ready, Optional<BigInteger> answerAge) {}

    public enum Intent {
        @JsonProperty("voter")
        VOTER,
        @JsonProperty("learner")
        LEARNER
    }

    public enum CommittedRole {
        @JsonProperty("none")
        NONE,
        @JsonProperty("voter")
        VOTER,
        @JsonProperty("learner")
        LEARNER
    }

    public enum Reachability {
        @JsonProperty("unknown")
        UNKNOWN,
        @JsonProperty("reachable")
        REACHABLE,
        @JsonProperty("unreachable")
        UNREACHABLE
    }
}
