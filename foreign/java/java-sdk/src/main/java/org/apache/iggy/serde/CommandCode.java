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

package org.apache.iggy.serde;

/**
 * TCP command codes for Iggy wire protocol.
 * Used by both blocking and async TCP clients.
 */
public interface CommandCode {

    int getValue();

    enum System implements CommandCode {
        PING(1),
        GET_STATS(10),
        GET_SNAPSHOT(11),
        GET_CLUSTER_METADATA(12),
        DESCRIBE_OPTIONS(13),
        BIND_SESSION(15),
        UPDATE_RESOURCE(16),
        GET_METADATA_CHANGES(17),
        RETIRE_GEO_ORIGIN(18),
        GET_CLUSTER_IDENTITY(19),
        GET_ME(20),
        GET_CLIENT(21),
        GET_ALL_CLIENTS(22),
        GET_NODE_RACKS(24),
        GET_CLUSTER_MEMBERS(700),
        GET_CLUSTER_OPERATION(701),
        MANAGE_CLUSTER(702),
        ATTEST_MIGRATION(703),
        IMPORT_PARTITION(704);

        private final int value;

        System(int value) {
            this.value = value;
        }

        @Override
        public int getValue() {
            return value;
        }
    }

    enum User implements CommandCode {
        GET(31),
        GET_ALL(32),
        CREATE(33),
        DELETE(34),
        // 35 is retired and must never be reused.
        UPDATE_PERMISSIONS(36),
        CHANGE_PASSWORD(37),
        LOGIN(38),
        LOGOUT(39),
        LOGIN_REGISTER(40);

        private final int value;

        User(int value) {
            this.value = value;
        }

        @Override
        public int getValue() {
            return value;
        }
    }

    enum PersonalAccessToken implements CommandCode {
        GET_ALL(41),
        CREATE(42),
        DELETE(43),
        LOGIN(44),
        LOGIN_REGISTER(45);

        private final int value;

        PersonalAccessToken(int value) {
            this.value = value;
        }

        @Override
        public int getValue() {
            return value;
        }
    }

    enum Messages implements CommandCode {
        POLL(100),
        SEND(101),
        // 103 and 104 are retired and must never be reused.
        GET_PARTITION_ROUTE(105),
        POLL_DEFERRED(106),
        CANCEL_DEFERRED_REQUEST(108),
        FETCH_MESSAGES(109),
        GET_PARTITION_EPOCH_ROUTE(110),
        FETCH_MESSAGES_FROM_REPLICA(111);

        private final int value;

        Messages(int value) {
            this.value = value;
        }

        @Override
        public int getValue() {
            return value;
        }
    }

    enum ConsumerOffset implements CommandCode {
        GET(120),
        STORE(121),
        DELETE(122);
        // 123 and 124 are retired and must never be reused.

        private final int value;

        ConsumerOffset(int value) {
            this.value = value;
        }

        @Override
        public int getValue() {
            return value;
        }
    }

    enum Stream implements CommandCode {
        GET(200),
        GET_ALL(201),
        CREATE(202),
        DELETE(203);
        // 204 is retired and must never be reused.

        private final int value;

        Stream(int value) {
            this.value = value;
        }

        @Override
        public int getValue() {
            return value;
        }
    }

    enum Topic implements CommandCode {
        GET(300),
        GET_ALL(301),
        CREATE(302),
        DELETE(303);
        // 304 is retired and must never be reused.

        private final int value;

        Topic(int value) {
            this.value = value;
        }

        @Override
        public int getValue() {
            return value;
        }
    }

    enum Partition implements CommandCode {
        CREATE(402),
        DELETE(403),
        GET_ALL(404);

        private final int value;

        Partition(int value) {
            this.value = value;
        }

        @Override
        public int getValue() {
            return value;
        }
    }

    enum Segment implements CommandCode {
        DELETE(503);

        private final int value;

        Segment(int value) {
            this.value = value;
        }

        @Override
        public int getValue() {
            return value;
        }
    }

    enum ConsumerGroup implements CommandCode {
        GET(600),
        GET_ALL(601),
        CREATE(602),
        DELETE(603),
        JOIN(604),
        LEAVE(605),
        SYNC(606);

        private final int value;

        ConsumerGroup(int value) {
            this.value = value;
        }

        @Override
        public int getValue() {
            return value;
        }
    }
}
