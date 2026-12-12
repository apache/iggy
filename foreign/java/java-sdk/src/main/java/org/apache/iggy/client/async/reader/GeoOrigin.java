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

import java.util.Objects;
import java.util.Optional;

/**
 * Where a message of an {@link IggyGeoConsumer} was written: the topic in this cluster, or the shadow topic that serves
 * the log of another datacenter.
 */
public final class GeoOrigin {
    private static final GeoOrigin LOCAL = new GeoOrigin(null);

    private final String name;

    private GeoOrigin(String name) {
        this.name = name;
    }

    /** The topic in this cluster. */
    public static GeoOrigin local() {
        return LOCAL;
    }

    /** The shadow topic of {@code origin}, the {@code shadow_origin} of its shadow stream. */
    public static GeoOrigin shadow(String origin) {
        return new GeoOrigin(Objects.requireNonNull(origin, "origin"));
    }

    /**
     * The origin of the datacenter that wrote the message: the {@code shadow_origin} of its shadow stream. Empty for the
     * topic in this cluster, because a client cannot read the origin of the cluster it is connected to.
     */
    public Optional<String> name() {
        return Optional.ofNullable(name);
    }

    /** Whether the message comes from the topic in this cluster. */
    public boolean isLocal() {
        return name == null;
    }

    /** Whether the message comes from a shadow topic. */
    public boolean isShadow() {
        return name != null;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof GeoOrigin origin && Objects.equals(name, origin.name);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(name);
    }

    @Override
    public String toString() {
        return name == null ? "local" : name;
    }
}
