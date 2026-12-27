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

package org.apache.iggy.client.async.tcp;

import org.apache.iggy.identifier.UserId;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Holds the builder-configured username and password and updates them when a committed self-rename or password change
 * proves the changed user is the builder user, including from a personal-access-token session.
 */
final class ConfiguredCredentials {
    private volatile Optional<String> username;
    private volatile Optional<String> password;
    private volatile Long configuredUserId;

    ConfiguredCredentials(String username, String password) {
        this.username = Optional.ofNullable(username);
        this.password = Optional.ofNullable(password);
    }

    boolean isPresent() {
        return username.isPresent() && password.isPresent();
    }

    String username() {
        return username.get();
    }

    String password() {
        return password.get();
    }

    void recordPasswordLogin(SessionLogin carrierLogin, long authenticatedUserId) {
        if (carrierLogin
                .username()
                .filter(name -> username.filter(name::equals).isPresent())
                .isPresent()) {
            configuredUserId = authenticatedUserId;
        }
    }

    void refreshFromPasswordSession(
            AsyncTcpConnection source,
            String oldUsername,
            Optional<String> nextUsername,
            Optional<String> nextPassword) {
        if (username.filter(oldUsername::equals).isPresent()) {
            nextUsername.ifPresent(value -> username = Optional.of(value));
            nextPassword.ifPresent(value -> password = Optional.of(value));
            configuredUserId = source.authenticatedUserId();
        }
    }

    /**
     * Updates the builder credentials after a committed password change or rename in a token session when the client
     * can prove the changed user is the builder user, leaving any remembered token sign-in unchanged.
     */
    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    CompletableFuture<Void> refreshFromTokenSession(SessionLogin.ParsedChange change, UsersTcpClient users) {
        Optional<String> configured = username;
        if (configured.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        if (change.targetUsername().isPresent()) {
            if (configured.get().equals(change.targetUsername().get())) {
                change.username().ifPresent(value -> username = Optional.of(value));
                change.password().ifPresent(value -> password = Optional.of(value));
            }
            return CompletableFuture.completedFuture(null);
        }
        if (change.targetUserId().isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        long targetId = change.targetUserId().getAsLong();
        Long knownId = configuredUserId;
        if (knownId != null) {
            if (knownId == targetId) {
                change.username().ifPresent(value -> username = Optional.of(value));
                change.password().ifPresent(value -> password = Optional.of(value));
            }
            return CompletableFuture.completedFuture(null);
        }
        if (users == null || change.password().isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return users.getUser(UserId.of(targetId)).handle((found, error) -> {
            if (error == null
                    && found.isPresent()
                    && username.filter(found.get().username()::equals).isPresent()) {
                configuredUserId = targetId;
                change.password().ifPresent(value -> password = Optional.of(value));
            }
            return null;
        });
    }
}
