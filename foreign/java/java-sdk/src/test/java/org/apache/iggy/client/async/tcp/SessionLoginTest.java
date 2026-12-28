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

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import org.apache.iggy.client.async.tcp.vsr.VsrHeaders;
import org.apache.iggy.identifier.UserId;
import org.apache.iggy.serde.BytesSerializer;
import org.apache.iggy.serde.CommandCode;
import org.apache.iggy.system.OptionsScope;
import org.apache.iggy.user.UserInfoDetails;
import org.apache.iggy.user.UserUpdate;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

class SessionLoginTest {
    private static final int PASSWORD = CommandCode.User.CHANGE_PASSWORD.getValue();
    private static final int UPDATE = CommandCode.System.UPDATE_RESOURCE.getValue();

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldApplyTokenSessionRenameOnlyToTheConfiguredUser(boolean byName) {
        ConfiguredCredentials credentials = new ConfiguredCredentials("alice", "original");
        SessionLogin login = new SessionLogin();
        ByteBuf body = Unpooled.buffer();
        body.writeByte(5).writeCharSequence("alice", StandardCharsets.UTF_8);
        body.writeByte(8).writeCharSequence("original", StandardCharsets.UTF_8);
        try {
            login.set(CommandCode.User.LOGIN.getValue(), ByteBufUtil.getBytes(body));
            credentials.recordPasswordLogin(login, 42);
        } finally {
            body.release();
        }

        credentials.refreshFromTokenSession(rename(byName ? UserId.of("bob") : UserId.of(7L)), null);
        credentials.awaitPendingRefresh().join();
        assertThat(credentials.username()).isEqualTo("alice");
        credentials.refreshFromTokenSession(rename(byName ? UserId.of("alice") : UserId.of(42L)), null);
        credentials.awaitPendingRefresh().join();
        assertThat(credentials.username()).isEqualTo("renamed");
        assertThat(credentials.password()).isEqualTo("original");

        var password = new SessionLogin.ParsedChange(
                OptionalLong.of(42), Optional.empty(), Optional.empty(), Optional.of("changed"));
        credentials.refreshFromTokenSession(password, null);
        credentials.awaitPendingRefresh().join();
        assertThat(credentials.password()).isEqualTo("changed");
    }

    @Test
    void shouldIgnoreAnUnverifiedNumericRenameAndKeepTokenLoginsSeparate() {
        ConfiguredCredentials credentials = new ConfiguredCredentials("alice", "original");
        SessionLogin token = new SessionLogin();
        assertThat(token.username()).isEmpty();
        token.set(CommandCode.PersonalAccessToken.LOGIN.getValue(), new byte[] {3, 'b', 'o', 'b'});
        assertThat(token.username()).isEmpty();
        credentials.recordPasswordLogin(token, 42);
        credentials.refreshFromTokenSession(rename(UserId.of(42L)), null);
        credentials.awaitPendingRefresh().join();
        assertThat(credentials.username()).isEqualTo("alice");
        assertThat(credentials.password()).isEqualTo("original");
    }

    @Test
    void shouldIgnoreEveryTruncatedPasswordChangeWithoutConsumingTheFrame() {
        ByteBuf frame = Unpooled.buffer().writeZero(VsrHeaders.HEADER_SIZE);
        try {
            frame.writeByte(1).writeByte(Integer.BYTES).writeIntLE(-1);
            frame.writeByte(3).writeCharSequence("old", StandardCharsets.UTF_8);
            frame.writeByte(3).writeCharSequence("new", StandardCharsets.UTF_8);
            for (int length = VsrHeaders.HEADER_SIZE; length < frame.writerIndex(); length++) {
                assertThat(SessionLogin.parseChange(PASSWORD, frame.slice(0, length)))
                        .isEmpty();
            }
            assertThat(SessionLogin.parseChange(PASSWORD, frame))
                    .contains(new SessionLogin.ParsedChange(
                            OptionalLong.of(0xffff_ffffL), Optional.empty(), Optional.empty(), Optional.of("new")));
            assertThat(frame.readerIndex()).isZero();
        } finally {
            frame.release();
        }
    }

    @ParameterizedTest
    @CsvSource({"1,3", "2,0", "3,4"})
    void shouldRejectInvalidUserIdentifiersEvenWithCompletePasswordFields(int kind, int length) {
        ByteBuf frame = Unpooled.buffer().writeZero(VsrHeaders.HEADER_SIZE);
        try {
            frame.writeByte(kind).writeByte(length).writeZero(length);
            frame.writeByte(1).writeByte('a').writeByte(1).writeByte('b');
            assertThat(SessionLogin.parseChange(PASSWORD, frame)).isEmpty();
        } finally {
            frame.release();
        }
    }

    @Test
    void shouldIgnoreARenameUnlessItIsAUserUpdate() {
        ByteBuf frame = renameFrame(UserId.of(42L));
        try {
            assertThat(SessionLogin.parseChange(UPDATE, frame)).isPresent();
            assertThat(SessionLogin.parseChange(CommandCode.User.GET.getValue(), frame))
                    .isEmpty();
            frame.setByte(VsrHeaders.HEADER_SIZE, OptionsScope.Topic.asCode());
            assertThat(SessionLogin.parseChange(UPDATE, frame)).isEmpty();
            frame.writerIndex(VsrHeaders.HEADER_SIZE);
            assertThat(SessionLogin.parseChange(UPDATE, frame)).isEmpty();
        } finally {
            frame.release();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldKeepConfiguredCredentialsWhenTheTargetCannotBeVerified(boolean lookupFailed) {
        ConfiguredCredentials credentials = new ConfiguredCredentials("alice", "original");
        UsersTcpClient users =
                new UsersTcpClient(() -> {
                    throw new AssertionError("unexpected network request");
                }) {
                    @Override
                    public CompletableFuture<Optional<UserInfoDetails>> getUser(UserId id) {
                        return lookupFailed
                                ? CompletableFuture.failedFuture(new IllegalStateException("unavailable"))
                                : CompletableFuture.completedFuture(Optional.empty());
                    }
                };
        var password = new SessionLogin.ParsedChange(
                OptionalLong.of(42), Optional.empty(), Optional.empty(), Optional.of("changed"));
        credentials.refreshFromTokenSession(password, users);
        credentials.awaitPendingRefresh().join();
        credentials.refreshFromTokenSession(rename(UserId.of(42L)), users);
        credentials.awaitPendingRefresh().join();
        assertThat(credentials.username()).isEqualTo("alice");
        assertThat(credentials.password()).isEqualTo("original");
    }

    @Test
    void shouldNeverCreateBuilderCredentialsFromAnUnrelatedSessionChange() {
        ConfiguredCredentials absent = new ConfiguredCredentials(null, null);
        absent.refreshFromTokenSession(rename(UserId.of("alice")), null);
        absent.awaitPendingRefresh().join();
        assertThat(absent.isPresent()).isFalse();
        ConfiguredCredentials incomplete = new ConfiguredCredentials("alice", null);
        incomplete.refreshFromTokenSession(rename(UserId.of("bob")), null);
        incomplete.awaitPendingRefresh().join();
        assertThat(incomplete.username()).isEqualTo("alice");
        assertThat(incomplete.isPresent()).isFalse();
    }

    private static SessionLogin.ParsedChange rename(UserId user) {
        ByteBuf frame = renameFrame(user);
        try {
            return SessionLogin.parseChange(UPDATE, frame).orElseThrow();
        } finally {
            frame.release();
        }
    }

    private static ByteBuf renameFrame(UserId user) {
        ByteBuf patch = BytesSerializer.toUpdateResource(
                user, UserUpdate.builder().username("renamed").build());
        return Unpooled.wrappedBuffer(Unpooled.buffer().writeZero(VsrHeaders.HEADER_SIZE), patch);
    }
}
