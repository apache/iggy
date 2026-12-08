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

import org.apache.iggy.exception.IggyException;

import java.util.Optional;

/**
 * An error of one topic of an {@link IggyGeoConsumer}, or of its search for shadow topics. The consumer stays usable
 * after it. The cause is the error itself: a {@link ReadException} for a read, with its partition in the topic of
 * {@link #origin()}.
 */
public final class GeoReadException extends IggyException {
    private final transient Optional<GeoOrigin> origin;
    private final transient Optional<String> stream;

    GeoReadException(GeoOrigin origin, String stream, Throwable cause) {
        super("Stream " + stream + " of origin " + origin + ": " + cause.getMessage(), cause);
        this.origin = Optional.of(origin);
        this.stream = Optional.of(stream);
    }

    private GeoReadException(Throwable cause) {
        super(String.valueOf(cause.getMessage()), cause);
        this.origin = Optional.empty();
        this.stream = Optional.empty();
    }

    /** An error of the consumer itself, such as a listing of the streams that failed. */
    static GeoReadException ofConsumer(Throwable cause) {
        return new GeoReadException(cause);
    }

    /** The origin of the topic of the error, empty for an error of the consumer itself. */
    public Optional<GeoOrigin> origin() {
        return origin;
    }

    /** The stream of the topic: the stream of the consumer or a shadow stream. Empty when {@link #origin()} is. */
    public Optional<String> stream() {
        return stream;
    }
}
