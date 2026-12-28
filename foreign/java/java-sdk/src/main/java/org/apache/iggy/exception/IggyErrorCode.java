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

package org.apache.iggy.exception;

import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

/**
 * Error codes returned by the Iggy server.
 *
 * <p>These codes correspond to the error codes defined in the Iggy server's iggy_error.rs.
 */
public enum IggyErrorCode {
    // General errors
    ERROR(1),
    INVALID_CONFIGURATION(2),
    INVALID_COMMAND(3),
    INVALID_FORMAT(4),
    FEATURE_UNAVAILABLE(5),
    INVALID_IDENTIFIER(6),
    RESOURCE_NOT_FOUND(20),
    STALE_CLIENT(30),

    // Authentication/Authorization errors
    UNAUTHENTICATED(40),
    UNAUTHORIZED(41),
    INVALID_CREDENTIALS(42),
    INVALID_USERNAME(43),
    INVALID_PASSWORD(44),
    INVALID_USER_STATUS(45),
    USER_ALREADY_EXISTS(46),
    USER_INACTIVE(47),
    CANNOT_DELETE_USER(48),
    CANNOT_CHANGE_PERMISSIONS(49),
    INVALID_PERSONAL_ACCESS_TOKEN_NAME(50),
    PERSONAL_ACCESS_TOKEN_ALREADY_EXISTS(51),
    PERSONAL_ACCESS_TOKENS_LIMIT_REACHED(52),
    INVALID_PERSONAL_ACCESS_TOKEN(53),
    PERSONAL_ACCESS_TOKEN_EXPIRED(54),
    TRANSIENT_NOT_COMMITTED(57),
    TRANSIENT_NOT_ACCEPTED(58),
    INVALID_ENCRYPTION_KEY(70),
    CANNOT_ENCRYPT_DATA(71),
    CANNOT_DECRYPT_DATA(72),
    ACCESS_TOKEN_MISSING(77),
    INVALID_ACCESS_TOKEN(78),

    // Wire decoding errors
    INVALID_SIZE_BYTES(80),
    INVALID_UTF8(81),
    INVALID_NUMBER_ENCODING(82),
    INVALID_BOOLEAN_VALUE(83),
    INVALID_NUMBER_VALUE(84),

    /**
     * The request is below the server's deduplication window. Its outcome is unknown;
     * resending can duplicate the write.
     */
    REQUEST_TOO_OLD(85),
    HISTORY_UNAVAILABLE(87),
    /** A committed lifecycle operation prevents this mutation. Retry as a new request. */
    LIFECYCLE_BUSY(88),
    NOT_PRIMARY(89),
    DEFERRED_POLL_CAPACITY_EXCEEDED(90),
    /**
     * The object store refused a read of tiered data for a reason that a retry does not change. Do not send the
     * request again.
     */
    TIERED_READ_FAILED(96),
    /**
     * The server sent this error in place of a reply above the reply size limit: a GetClients reply, or a reply to a
     * read of streams, topics, partitions, consumer groups, users, tokens, options, stats or cluster metadata. The
     * connection stays open. For a list, the page methods return the same items in smaller replies.
     */
    REPLY_TOO_LARGE(97),
    EPOCH_ROUTES_REQUIRED(98),
    REPLY_NEEDS_NEWER_PROTOCOL(99),

    // Client errors
    CLIENT_NOT_FOUND(100),

    // Stream errors
    CANNOT_CREATE_STREAM_DIRECTORY(1001),
    STREAM_ID_NOT_FOUND(1009),
    STREAM_NAME_NOT_FOUND(1010),
    STREAM_NAME_ALREADY_EXISTS(1012),
    INVALID_STREAM_NAME(1013),
    INVALID_STREAM_ID(1014),
    TOO_MANY_STREAMS(1020),
    SHADOW_STREAM_READ_ONLY(1021),

    // Topic errors
    CANNOT_CREATE_TOPIC_DIRECTORY(2001),
    TOPIC_ID_NOT_FOUND(2010),
    TOPIC_NAME_NOT_FOUND(2011),
    TOPIC_NAME_ALREADY_EXISTS(2013),
    INVALID_TOPIC_NAME(2014),
    TOO_MANY_PARTITIONS(2015),
    INVALID_TOPIC_ID(2016),
    INVALID_REPLICATION_FACTOR(2018),
    TOO_MANY_TOPICS(2021),
    PARTITIONS_LIMIT_REACHED(2022),
    PARTITION_RESIZE_DISABLED(2023),

    // Partition errors
    PARTITION_NOT_FOUND(3007),
    PARTITION_ID_SPACE_EXHAUSTED(3013),
    PARTITION_HISTORY_CHANGED(3014),

    // Consumer offset errors
    CONSUMER_OFFSET_NOT_FOUND(3021),
    TOO_MANY_CONSUMER_OFFSETS(3024),

    // Segment errors
    SEGMENT_NOT_FOUND(4000),
    SEGMENT_CLOSED(4001),
    INVALID_SEGMENT_SIZE(4002),
    CANNOT_CREATE_SEGMENT_LOG_FILE(4003),

    // Message errors
    /** The read found damaged data, which a retry does not change. */
    CANNOT_READ_MESSAGE(4011),
    TOO_BIG_MESSAGE_PAYLOAD(4022),
    TOO_MANY_MESSAGES(4023),
    /** Obsolete: nothing raises it, because an empty payload is valid. */
    EMPTY_MESSAGE_PAYLOAD(4024),
    INVALID_MESSAGE_CHECKSUM(4027),
    INVALID_OFFSET(4100),

    // Resource option errors
    UNSUPPORTED_OPTION_KEY(4041),
    INVALID_OPTION_VALUE(4042),
    OPTIONS_BLOCK_TOO_LARGE(4043),
    OPTION_NOT_UPDATABLE(4103),
    OPTION_NOT_RESETTABLE(4104),
    READ_ONLY_OPTION(4105),
    STREAM_ENCRYPTION_UNAVAILABLE(4106),
    UNSUPPORTED_CRITICAL_OPTION(4107),
    CANNOT_MODIFY_ROOT_USER(4108),

    // Storage errors
    FREE_SPACE_RESERVE_REACHED(4109),

    // Consumer group errors
    CONSUMER_GROUP_ID_NOT_FOUND(5000),
    INVALID_CONSUMER_GROUP_ID(5002),
    CONSUMER_GROUP_NAME_NOT_FOUND(5003),
    CONSUMER_GROUP_NAME_ALREADY_EXISTS(5004),
    INVALID_CONSUMER_GROUP_NAME(5005),
    CONSUMER_GROUP_MEMBER_NOT_FOUND(5006),
    CONSUMER_GROUP_PARTITION_NOT_OWNED(5009),
    TOO_MANY_CONSUMER_GROUPS(5010),

    // Snapshot errors
    SNAPSHOT_FILE_COMPLETION_FAILED(9000),

    // VSR protocol errors
    INCOMPATIBLE_PROTOCOL_VERSION(14003),
    SESSION_MISMATCH(14004),
    REQUEST_ID_EXHAUSTED(14005),
    OPERATION_UNCERTAIN(14006),
    LANE_BLOCKED(14007),
    OPERATION_NOT_RETAINED(14008),
    PARTITION_LANE_BLOCKED(14009),
    FETCH_PROGRESS_UNCERTAIN(14010),

    // Cluster membership errors
    CLUSTER_REVISION_CHANGED(15000),
    CLUSTER_REQUEST_MISMATCH(15001),
    CLUSTER_OPERATION_ACTIVE(15002),
    CLUSTER_OPERATION_NOT_FOUND(15003),
    CLUSTER_NODE_CONFLICT(15004),
    CLUSTER_HISTORY_FULL(15005),
    CLUSTER_JOIN_REQUIRES_AUTH(15006),
    CLUSTER_ADMISSION_REFUSED(15007),
    CLUSTER_INVALID_ADMISSION_EXPIRY(15008),
    CLUSTER_MOVE_TARGET_UNCHANGED(15009),
    CLUSTER_MOVE_PRIMARY_NOT_IN_TARGET(15010),
    CLUSTER_NODE_STORAGE_UNKNOWN(15011),
    CLUSTER_CONFIGURATION_EPOCH_EXHAUSTED(15012),
    CLUSTER_STATIC_DISK_CONFLICT(15013),
    CLUSTER_TRANSITION_MISMATCH(15014),
    CLUSTER_TRANSITION_OUT_OF_ORDER(15015),
    CLUSTER_PLACEMENT_STALE(15030),
    CLUSTER_NODE_UNKNOWN(15031),
    CLUSTER_PLACEMENT_REFUSED(15032),
    CLUSTER_SPARE_IN_USE(15033),
    CLUSTER_OPERATION_FINISHED(15034),
    CLUSTER_NOT_METADATA_VOTER(15040),
    CLUSTER_NOT_BOUND_LEARNER(15041),
    CLUSTER_METADATA_GROUP_TOO_SMALL(15042),
    CLUSTER_METADATA_PRIMARY_NOT_IN_TARGET(15043),
    CLUSTER_MOVE_TARGET_NOT_METADATA_VOTER(15044),
    CLUSTER_NODE_HOLDS_COPIES(15045),
    CLUSTER_VOTER_CERTIFICATE_UNPINNED(15046),
    CLUSTER_METADATA_QUORUM_UNAVAILABLE(15047),
    CLUSTER_CUT_COMMITTED(15048),
    CLUSTER_METADATA_VOTER_REMOVED(15049),
    CLUSTER_STORE_CLAIM_HELD(15051),
    CLUSTER_STORE_OBJECTS_HELD(15052),
    CLUSTER_ACTIVATION_REQUIRES_AUTH(15053),
    CLUSTER_ACTIVATION_LEVEL_MISMATCH(15054),
    CLUSTER_ACTIVATION_CANCELLATION_CLOSED(15055),
    CLUSTER_STORE_AUTHORITY_UNKNOWN(15056),
    CLUSTER_MIGRATED(15057),
    CLUSTER_IMPORT_CLOSED(15058),
    CLUSTER_MIGRATION_PRODUCER_STATE(15059),
    CLUSTER_ATTESTATION_MISMATCH(15060),
    CLUSTER_MIGRATION_UNSUPPORTED_PROFILE(15061),
    CLUSTER_IMPORT_NOT_EMPTY(15062),
    CLUSTER_MIGRATION_RECEIPT_MISMATCH(15063),
    CLUSTER_IMPORT_SIGNATURE_INVALID(15064),
    CLUSTER_ORIGIN_RECOVERY_PENDING(15065),

    // Unknown error code
    UNKNOWN(-1);

    private static final Map<Integer, IggyErrorCode> CODE_MAP = new HashMap<>();

    static {
        for (IggyErrorCode errorCode : values()) {
            CODE_MAP.put(errorCode.code, errorCode);
        }
    }

    private final int code;

    IggyErrorCode(int code) {
        this.code = code;
    }

    /**
     * Returns the numeric error code.
     *
     * @return the error code
     */
    public int getCode() {
        return code;
    }

    /**
     * Returns the IggyErrorCode for the given numeric code.
     *
     * @param code the numeric error code
     * @return the corresponding IggyErrorCode, or UNKNOWN if not found
     */
    public static IggyErrorCode fromCode(int code) {
        return CODE_MAP.getOrDefault(code, UNKNOWN);
    }

    /**
     * Returns the IggyErrorCode for the given string code.
     *
     * @param code the string error code (can be numeric or enum name)
     * @return the corresponding IggyErrorCode, or UNKNOWN if not found
     */
    public static IggyErrorCode fromString(String code) {
        if (StringUtils.isBlank(code)) {
            return UNKNOWN;
        }
        try {
            int numericCode = Integer.parseInt(code);
            return fromCode(numericCode);
        } catch (NumberFormatException e) {
            try {
                return valueOf(code.toUpperCase(Locale.ROOT).replace(".", "_").replace(" ", "_"));
            } catch (IllegalArgumentException ex) {
                return UNKNOWN;
            }
        }
    }
}
