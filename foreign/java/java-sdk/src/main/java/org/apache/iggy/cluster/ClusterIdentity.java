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

import java.util.Optional;

/**
 * What tells one cluster apart from every other one, as any of its nodes reports it.
 *
 * <p>A caller that was given an address and a name checks them against this answer before it trusts the cluster
 * behind the address.
 *
 * @param name       the cluster name, {@code "single-node"} on a server running without clustering
 * @param geoOrigin  the name of the cluster among the datacenters of its geo topics, empty when it has none
 * @param clusterUid the id of the cluster, empty until its first metadata operation committed
 */
public record ClusterIdentity(String name, Optional<String> geoOrigin, Optional<ClusterUid> clusterUid) {

    public ClusterIdentity {
        // The binary reply carries a cluster without an origin as an empty name, and HTTP as null.
        geoOrigin = geoOrigin.filter(origin -> !origin.isEmpty());
    }
}
