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
import org.apache.iggy.user.IdentityInfo;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongFunction;

/**
 * Holds the builder-configured username and password and updates them when a committed self-rename or password change
 * proves the changed user is the builder user, including from a personal-access-token session.
 */
final class ConfiguredCredentials {
    private static final int MAX_CACHED_NON_MATCHING_IDS = 256;
    private static final CompletableFuture<Void> COMPLETED = CompletableFuture.completedFuture(null);

    private volatile Optional<String> username;
    private volatile Optional<String> password;
    private volatile Long configuredUserId;
    private final Set<Long> nonMatchingUserIds = ConcurrentHashMap.newKeySet();
    private volatile CompletableFuture<Void> pendingRefresh = COMPLETED;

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

    CompletableFuture<Void> awaitPendingRefresh() {
        return pendingRefresh;
    }

    CompletableFuture<IdentityInfo> loginWith(UsersTcpClient users, long deadline) {
        CompletableFuture<Void> refresh = pendingRefresh;
        if (refresh.isDone()) {
            return users.loginWithoutRedirect(username(), password(), deadline);
        }
        return refresh.handle((ignored, err) -> null)
                .thenCompose(ignored -> users.loginWithoutRedirect(username(), password(), deadline));
    }

    void recordPasswordLogin(SessionLogin carrierLogin, long authenticatedUserId) {
        if (carrierLogin
                .username()
                .filter(name -> username.filter(name::equals).isPresent())
                .isPresent()) {
            configuredUserId = authenticatedUserId;
            nonMatchingUserIds.remove(authenticatedUserId);
        }
    }

    void refreshFromPasswordSession(
            AsyncTcpConnection source,
            String oldUsername,
            Optional<String> nextUsername,
            Optional<String> nextPassword) {
        if (username.filter(oldUsername::equals).isPresent()) {
            nextUsername.ifPresent(value -> {
                username = Optional.of(value);
                nonMatchingUserIds.clear();
            });
            nextPassword.ifPresent(value -> password = Optional.of(value));
            configuredUserId = source.authenticatedUserId();
            nonMatchingUserIds.remove(configuredUserId);
        }
    }

    /**
     * Updates the builder credentials after a committed password change or rename in a token session when the client
     * can prove the changed user is the builder user, leaving any remembered token sign-in unchanged. Any required
     * {@code getUser} check runs on the side without delaying the caller's reply.
     */
    @SuppressWarnings({"checkstyle:CyclomaticComplexity", "checkstyle:NPathComplexity"})
    void refreshFromTokenSession(SessionLogin.ParsedChange change, UsersTcpClient users) {
        Optional<String> configured = username;
        if (configured.isEmpty()) {
            return;
        }
        if (change.targetUsername().isPresent()) {
            if (configured.get().equals(change.targetUsername().get())) {
                change.username().ifPresent(value -> {
                    username = Optional.of(value);
                    nonMatchingUserIds.clear();
                });
                change.password().ifPresent(value -> password = Optional.of(value));
            }
            return;
        }
        if (change.targetUserId().isEmpty()) {
            return;
        }
        long targetId = change.targetUserId().getAsLong();
        Long knownId = configuredUserId;
        if (knownId != null) {
            if (knownId == targetId) {
                change.username().ifPresent(value -> {
                    username = Optional.of(value);
                    nonMatchingUserIds.clear();
                });
                change.password().ifPresent(value -> password = Optional.of(value));
            }
            return;
        }
        if (users == null || change.password().isEmpty() || nonMatchingUserIds.contains(targetId)) {
            return;
        }
        synchronized (this) {
            CompletableFuture<Void> previous = pendingRefresh;
            pendingRefresh = previous.handle((ignored, err) -> null)
                    .thenCompose(ignored -> users.getUser(UserId.of(targetId)).handle((found, error) -> {
                        if (error == null && found.isPresent()) {
                            if (username.filter(found.get().username()::equals).isPresent()) {
                                configuredUserId = targetId;
                                nonMatchingUserIds.remove(targetId);
                                change.password().ifPresent(value -> password = Optional.of(value));
                            } else if (nonMatchingUserIds.size() < MAX_CACHED_NON_MATCHING_IDS) {
                                nonMatchingUserIds.add(targetId);
                            }
                        }
                        return null;
                    }));
        }
    }

    record PendingReplay(AsyncTcpConnection connection, CompletableFuture<?> signIn) {}

    /** The login that automatic sign-ins replay. Its identity marks one explicit sign-in, its login can change. */
    static final class RememberedLogin implements LongFunction<CompletableFuture<IdentityInfo>> {
        private volatile LongFunction<CompletableFuture<IdentityInfo>> login;
        private SessionLogin credentials;
        private final long userId;

        RememberedLogin(LongFunction<CompletableFuture<IdentityInfo>> login, SessionLogin credentials, long userId) {
            this.login = login;
            this.credentials = credentials;
            this.userId = userId;
        }

        LongFunction<CompletableFuture<IdentityInfo>> login() {
            return login;
        }

        SessionLogin credentials() {
            return credentials;
        }

        long userId() {
            return userId;
        }

        void update(LongFunction<CompletableFuture<IdentityInfo>> nextLogin, SessionLogin nextCredentials) {
            this.login = nextLogin;
            this.credentials = nextCredentials;
        }

        @Override
        public CompletableFuture<IdentityInfo> apply(long deadline) {
            return login.apply(deadline);
        }
    }
}
