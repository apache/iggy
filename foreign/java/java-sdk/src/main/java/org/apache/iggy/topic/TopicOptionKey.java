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

package org.apache.iggy.topic;

import org.apache.iggy.system.OptionKey;

import static org.apache.iggy.system.OptionSpec.FLAG_CRITICAL;
import static org.apache.iggy.system.OptionSpec.FLAG_RESETTABLE;
import static org.apache.iggy.system.OptionSpec.FLAG_UPDATABLE;

/**
 * The option keys of a topic, in catalog order.
 *
 * <p>An update may set {@code name}, {@code message_expiry}, {@code max_topic_size},
 * {@code local_retention_age} and {@code local_retention_size}, and reset the last four to their
 * defaults. It may also turn {@code tiered_storage} on, never off and never back to its default. On a geo
 * topic it may set the six durations from {@code fresh_upload_interval} to
 * {@code long_term_rewrite_max_interval}, and switch {@code geo_mode} between {@code geo} and
 * {@code geo_tiered}. On any topic it may set {@code read_cache_size} and {@code read_ahead}. None of these
 * nine has a default, so the server refuses a reset of them. With the two local retention limits they are
 * the only keys an update changes on a geo topic. Every other key is fixed at create.
 */
public enum TopicOptionKey implements OptionKey {
    NAME("name", FLAG_UPDATABLE),
    COMPRESSION_ALGORITHM("compression_algorithm", 0),
    MESSAGE_EXPIRY("message_expiry", FLAG_UPDATABLE | FLAG_RESETTABLE),
    MAX_TOPIC_SIZE("max_topic_size", FLAG_UPDATABLE | FLAG_RESETTABLE),
    SEGMENT_SIZE("segment_size", 0),
    DURABILITY("durability", 0),
    CONSUMER_OFFSET_DURABILITY("consumer_offset_durability", 0),
    PARTITION_RESIZE_POLICY("partition_resize_policy", 0),
    MESSAGES_REQUIRED_TO_SAVE("messages_required_to_save", 0),
    SIZE_OF_MESSAGES_REQUIRED_TO_SAVE("size_of_messages_required_to_save", 0),
    PREALLOCATE_SEGMENTS("preallocate_segments", 0),
    REPLICATION_FACTOR("replication_factor", 0),
    SEGMENT_MAX_AGE("segment_max_age", FLAG_CRITICAL),
    TIERED_STORAGE("tiered_storage", FLAG_UPDATABLE | FLAG_CRITICAL),
    LOCAL_RETENTION_AGE("local_retention_age", FLAG_UPDATABLE | FLAG_RESETTABLE),
    LOCAL_RETENTION_SIZE("local_retention_size", FLAG_UPDATABLE | FLAG_RESETTABLE),
    TOPIC_TYPE("topic_type", FLAG_CRITICAL),
    GEO_MODE("geo_mode", FLAG_UPDATABLE | FLAG_CRITICAL),
    FRESH_UPLOAD_INTERVAL("fresh_upload_interval", FLAG_UPDATABLE),
    CONSUMER_OFFSET_UPLOAD_INTERVAL("consumer_offset_upload_interval", FLAG_UPDATABLE),
    POSITIONS_PUBLISH_INTERVAL("positions_publish_interval", FLAG_UPDATABLE),
    TOMBSTONE_GRACE("tombstone_grace", FLAG_UPDATABLE),
    POSITIONS_RESUME_TIMEOUT("positions_resume_timeout", FLAG_UPDATABLE),
    LONG_TERM_REWRITE_MAX_INTERVAL("long_term_rewrite_max_interval", FLAG_UPDATABLE),
    READ_CACHE_SIZE("read_cache_size", FLAG_UPDATABLE),
    READ_AHEAD("read_ahead", FLAG_UPDATABLE);

    private final String value;
    private final int flags;

    TopicOptionKey(String value, int flags) {
        this.value = value;
        this.flags = flags;
    }

    @Override
    public String value() {
        return value;
    }

    @Override
    public int flags() {
        return flags;
    }

    @Override
    public boolean enableOnly() {
        return this == TIERED_STORAGE;
    }
}
