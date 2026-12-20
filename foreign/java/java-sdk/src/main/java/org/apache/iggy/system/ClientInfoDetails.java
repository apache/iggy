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

package org.apache.iggy.system;

import java.util.List;
import java.util.Optional;

/** A connected client and the consumer groups that it joined. The fields are those of {@link ClientInfo}. */
public record ClientInfoDetails(
        Long clientId,
        Optional<Long> userId,
        String address,
        String transport,
        Long consumerGroupsCount,
        List<ConsumerGroupInfo> consumerGroups) {
    public ClientInfoDetails(ClientInfo clientInfo, List<ConsumerGroupInfo> consumerGroups) {
        this(
                clientInfo.clientId(),
                clientInfo.userId(),
                clientInfo.address(),
                clientInfo.transport(),
                clientInfo.consumerGroupsCount(),
                consumerGroups);
    }
}
