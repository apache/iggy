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

import java.util.Optional;

/**
 * A connected client.
 *
 * @param userId the signed-in user, 0 for the root user, or empty for a client that has not signed in
 * @param transport over TCP {@code Tcp}, {@code Quic}, {@code WebSocket}, {@code Ipc} or {@code Unknown}, and over
 *     HTTP the text of the server: {@code TCP}, {@code QUIC}, {@code HTTP}, {@code WebSocket}, {@code IPC} or
 *     {@code Unknown}
 */
public record ClientInfo(
        Long clientId, Optional<Long> userId, String address, String transport, Long consumerGroupsCount) {}
