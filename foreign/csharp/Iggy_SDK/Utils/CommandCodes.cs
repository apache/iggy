// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

namespace Apache.Iggy.Utils;

internal static class CommandCodes
{
    internal const int PING_CODE = 1;
    internal const int GET_STATS_CODE = 10;
    internal const int GET_SNAPSHOT_CODE = 11;
    internal const int GET_CLUSTER_METADATA_CODE = 12;
    internal const int DESCRIBE_OPTIONS_CODE = 13;
    internal const int BIND_SESSION_CODE = 15;
    internal const int UPDATE_RESOURCE_CODE = 16;
    internal const int GET_METADATA_CHANGES_CODE = 17;
    internal const int RETIRE_GEO_ORIGIN_CODE = 18;
    internal const int GET_CLUSTER_IDENTITY_CODE = 19;
    internal const int GET_ME_CODE = 20;
    internal const int GET_CLIENT_CODE = 21;
    internal const int GET_CLIENTS_CODE = 22;
    internal const int GET_IPC_KEY_CODE = 23;
    internal const int GET_NODE_RACKS_CODE = 24;
    internal const int GET_USER_CODE = 31;
    internal const int GET_USERS_CODE = 32;
    internal const int CREATE_USER_CODE = 33;
    internal const int DELETE_USER_CODE = 34;
    // 35 was UpdateUser and must never be reused.
    internal const int UPDATE_PERMISSIONS_CODE = 36;
    internal const int CHANGE_PASSWORD_CODE = 37;
    internal const int LOGIN_USER_CODE = 38;
    internal const int LOGOUT_USER_CODE = 39;
    internal const int LOGIN_REGISTER_CODE = 40;
    internal const int GET_PERSONAL_ACCESS_TOKENS_CODE = 41;
    internal const int CREATE_PERSONAL_ACCESS_TOKEN_CODE = 42;
    internal const int DELETE_PERSONAL_ACCESS_TOKEN_CODE = 43;
    internal const int LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE = 44;
    internal const int LOGIN_REGISTER_WITH_PAT_CODE = 45;
    internal const int POLL_MESSAGES_CODE = 100;
    internal const int SEND_MESSAGES_CODE = 101;
    // 103 and 104 are retired and must never be reused.
    internal const int GET_PARTITION_ROUTE_CODE = 105;
    internal const int POLL_MESSAGES_DEFERRED_CODE = 106;
    internal const int CANCEL_DEFERRED_REQUEST_CODE = 108;
    internal const int FETCH_MESSAGES_CODE = 109;
    internal const int GET_PARTITION_EPOCH_ROUTE_CODE = 110;
    internal const int FETCH_MESSAGES_FROM_REPLICA_CODE = 111;
    internal const int GET_CONSUMER_OFFSET_CODE = 120;
    internal const int STORE_CONSUMER_OFFSET_CODE = 121;
    internal const int DELETE_CONSUMER_OFFSET_CODE = 122;
    // 123 and 124 are retired and must never be reused.
    internal const int GET_GEO_POSITIONS_CODE = 125;
    internal const int GET_STREAM_CODE = 200;
    internal const int GET_STREAMS_CODE = 201;
    internal const int CREATE_STREAM_CODE = 202;
    internal const int DELETE_STREAM_CODE = 203;
    // 204 was UpdateStream and must never be reused.
    internal const int GET_TOPIC_CODE = 300;
    internal const int GET_TOPICS_CODE = 301;
    internal const int CREATE_TOPIC_CODE = 302;
    internal const int DELETE_TOPIC_CODE = 303;
    // 304 was UpdateTopic and must never be reused.
    internal const int CREATE_PARTITIONS_CODE = 402;
    internal const int DELETE_PARTITIONS_CODE = 403;
    internal const int GET_PARTITIONS_CODE = 404;
    internal const int GET_SHADOW_PARTITION_CODE = 405;
    internal const int GET_PARTITION_END_CODE = 406;
    internal const int DELETE_SEGMENTS_CODE = 503;
    internal const int GET_CONSUMER_GROUP_CODE = 600;
    internal const int GET_CONSUMER_GROUPS_CODE = 601;
    internal const int CREATE_CONSUMER_GROUP_CODE = 602;
    internal const int DELETE_CONSUMER_GROUP_CODE = 603;
    internal const int JOIN_CONSUMER_GROUP_CODE = 604;
    internal const int LEAVE_CONSUMER_GROUP_CODE = 605;
    internal const int SYNC_CONSUMER_GROUP_CODE = 606;
    internal const int GET_CLUSTER_MEMBERS_CODE = 700;
    internal const int GET_CLUSTER_OPERATION_CODE = 701;
    internal const int MANAGE_CLUSTER_CODE = 702;
    internal const int ATTEST_MIGRATION_CODE = 703;
    internal const int IMPORT_PARTITION_CODE = 704;
}
