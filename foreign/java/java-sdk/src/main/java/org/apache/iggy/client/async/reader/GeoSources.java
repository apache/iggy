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

/** The topics of a geo topic that an {@link IggyGeoConsumer} reads. */
public enum GeoSources {
    /** The topic in this cluster and each of its shadow topics. */
    BOTH,
    /** Only the topic in this cluster: the messages written in this datacenter. */
    LOCAL_ONLY,
    /** Only the shadow topics: the messages written in the other datacenters. */
    SHADOWS_ONLY;

    boolean readsLocal() {
        return this != SHADOWS_ONLY;
    }

    boolean readsShadows() {
        return this != LOCAL_ONLY;
    }
}
