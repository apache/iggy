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

import io.netty.channel.IoEventLoop;
import io.netty.channel.IoEventLoopGroup;
import io.netty.channel.nio.NioIoHandle;
import io.netty.util.concurrent.EventExecutor;
import org.apache.commons.lang3.StringUtils;
import org.apache.iggy.client.async.tcp.vsr.ConsensusSession;
import org.apache.iggy.client.async.tcp.vsr.VsrFrameDecoder;
import org.apache.iggy.client.async.tcp.vsr.VsrHeaders;
import org.apache.iggy.config.RetryPolicy;
import org.apache.iggy.config.TcpConnectionString;
import org.apache.iggy.exception.IggyInvalidArgumentException;
import org.apache.iggy.exception.IggyMissingCredentialsException;
import org.apache.iggy.message.DeferredPollOptions;
import org.apache.iggy.serde.BytesDeserializer;

import java.io.File;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * Builder for creating configured AsyncIggyTcpClient instances.
 *
 * <p>Example usage:
 * <pre>{@code
 * // Basic usage with explicit connect and login
 * var client = AsyncIggyTcpClient.builder()
 *     .host("localhost")
 *     .port(8090)
 *     .build();
 * client.connect().join();
 * client.users().login("iggy", "iggy").join();
 *
 * // Convenience method with auto-login
 * var client = AsyncIggyTcpClient.builder()
 *     .host("localhost")
 *     .port(8090)
 *     .credentials("iggy", "iggy")
 *     .buildAndLogin()
 *     .join();
 *
 * // With TLS enabled
 * var client = AsyncIggyTcpClient.builder()
 *     .host("iggy-server.example.com")
 *     .port(8090)
 *     .enableTls()
 *     .credentials("admin", "secret")
 *     .buildAndLogin()
 *     .join();
 *
 * // Many clients on one caller-owned event loop group
 * var group = new MultiThreadIoEventLoopGroup(2, NioIoHandler.newFactory());
 * var producer = AsyncIggyTcpClient.builder().eventLoopGroup(group).build();
 * var consumer = AsyncIggyTcpClient.builder().eventLoopGroup(group).build();
 * // ... close both clients, then:
 * group.shutdownGracefully();
 * }</pre>
 *
 * @see AsyncIggyTcpClient#builder()
 */
public final class AsyncIggyTcpClientBuilder {
    /** The smallest frame that holds a fetch reply of the most partitions with one record of the largest size. */
    static final long MIN_MAX_VSR_FRAME_SIZE = VsrHeaders.HEADER_SIZE
            + BytesDeserializer.FETCH_SECTIONS_COUNT_BYTES
            + (long) FetchMessages.MAX_PARTITIONS_PER_REQUEST * BytesDeserializer.FETCH_SECTION_BYTES
            + DeferredPollOptions.MAX_RECORD_SIZE;

    private String host = "localhost";
    private Integer port = 8090;
    private String username;
    private String password;
    private boolean enableTls = false;
    private File tlsCertificate;
    private Duration connectionTimeout;
    private Duration requestTimeout;
    private RetryPolicy retryPolicy;
    private Duration acquireTimeout;
    private Duration heartbeatInterval = Duration.ofSeconds(5);
    private int maxPendingOperations = ConsensusSession.DEFAULT_MAX_PENDING_OPERATIONS;
    private long maxPendingOperationBytes = ConsensusSession.DEFAULT_MAX_PENDING_OPERATION_BYTES;
    private long maxVsrFrameSize = VsrFrameDecoder.DEFAULT_MAX_FRAME_SIZE;
    private int ioThreads = AsyncTcpConnection.DEFAULT_IO_THREADS;
    private IoEventLoopGroup eventLoopGroup;
    private Duration shutdownQuietPeriod;
    private Duration shutdownTimeout;
    private String clientRack;

    public AsyncIggyTcpClientBuilder() {}

    /**
     * Sets the host address for the Iggy server.
     *
     * @param host the host address
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder host(String host) {
        this.host = host;
        return this;
    }

    /**
     * Sets the port for the Iggy server.
     *
     * @param port the port number
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder port(Integer port) {
        this.port = port;
        return this;
    }

    /**
     * Sets the credentials for authentication.
     * These credentials are stored and can be used with {@link AsyncIggyTcpClient#login()}.
     *
     * @param username the username
     * @param password the password
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder credentials(String username, String password) {
        this.username = username;
        this.password = password;
        return this;
    }

    /**
     * Enables or disables TLS for the TCP connection.
     *
     * @param enableTls whether to enable TLS
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder tls(boolean enableTls) {
        this.enableTls = enableTls;
        return this;
    }

    /**
     * Enables TLS for the TCP connection.
     *
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder enableTls() {
        this.enableTls = true;
        return this;
    }

    /**
     * Sets a custom trusted certificate (PEM file) to validate the server certificate.
     *
     * @param tlsCertificate the PEM file containing the certificate or CA chain
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder tlsCertificate(File tlsCertificate) {
        this.tlsCertificate = tlsCertificate;
        return this;
    }

    /**
     * Sets a custom trusted certificate (PEM file path) to validate the server certificate.
     *
     * @param tlsCertificatePath the PEM file path containing the certificate or CA chain
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder tlsCertificate(String tlsCertificatePath) {
        this.tlsCertificate = StringUtils.isBlank(tlsCertificatePath) ? null : new File(tlsCertificatePath);
        return this;
    }

    /**
     * Sets the host, port, credentials and TLS options from a connection string.
     *
     * <p>The format is {@code iggy://<username>:<password>@<host>:<port>?<options>}, with
     * {@code tls=true|false}, {@code tls_ca_file=<path>} and {@code client_rack=<rack>} as the supported options.
     * Settings that are not in the connection string keep their current values, so a string
     * without {@code tls} leaves an earlier {@link #enableTls()} in place.
     *
     * @param connectionString the connection string, for example {@code iggy://iggy:iggy@localhost:8090?tls=true}
     * @return this builder
     * @throws IggyInvalidArgumentException if the connection string is invalid
     * @see TcpConnectionString
     */
    public AsyncIggyTcpClientBuilder fromConnectionString(String connectionString) {
        TcpConnectionString parsed = TcpConnectionString.parse(connectionString);
        host(parsed.host());
        port(parsed.port());
        credentials(parsed.username(), parsed.password());
        parsed.tls().ifPresent(this::tls);
        parsed.tlsCaFile().ifPresent(this::tlsCertificate);
        parsed.clientRack().ifPresent(this::clientRack);
        return this;
    }

    boolean isTlsEnabled() {
        return enableTls;
    }

    File tlsCertificateFile() {
        return tlsCertificate;
    }

    /**
     * Sets channel acquire timeout
     *
     * @param acquireTimeout the acquire timeout duration
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder acquireTimeout(Duration acquireTimeout) {
        this.acquireTimeout = acquireTimeout;
        return this;
    }

    /**
     * Sets how often the client sends a heartbeat while connected. The value
     * should not exceed the server's configured heartbeat interval.
     *
     * <p>The heartbeat also paces recovery: one that fails starts a new redial
     * burst, and one that finds the session lost after a burst ran out signs in
     * again, each with a fresh retry budget. See {@link RetryPolicy}.
     *
     * @param heartbeatInterval the heartbeat interval
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder heartbeatInterval(Duration heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
        return this;
    }

    /**
     * Sets the rack, or zone, of the client. A fetch of a consumer that stores no offset and starts at no stored offset
     * then reads from an in-sync replica in this rack, and a send without a key or partition goes to the partitions
     * whose primary is in it. A partition with no such replica, or whose replica refuses the read, reads from its
     * primary. {@code pollMessages}, deferred polls and every read of a consumer group stay on the primary. Without a
     * rack, the default, the client reads from and sends to the primaries only. A blank rack is refused.
     *
     * @param clientRack the rack of the client, or null for none
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder clientRack(String clientRack) {
        this.clientRack = clientRack;
        return this;
    }

    String clientRack() {
        return clientRack;
    }

    /**
     * Sets the largest inbound VSR frame the client will buffer.
     *
     * @param maxVsrFrameSize maximum frame size in bytes, including the VSR header
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder maxVsrFrameSize(long maxVsrFrameSize) {
        this.maxVsrFrameSize = maxVsrFrameSize;
        return this;
    }

    /**
     * Sets the connection timeout.
     *
     * @param connectionTimeout the connection timeout duration
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder connectionTimeout(Duration connectionTimeout) {
        this.connectionTimeout = connectionTimeout;
        return this;
    }

    /**
     * Sets the request timeout.
     *
     * @param requestTimeout the request timeout duration
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder requestTimeout(Duration requestTimeout) {
        this.requestTimeout = requestTimeout;
        return this;
    }

    /**
     * Sets the retry policy for the redials after a connection loss. It bounds
     * one burst, and a heartbeat starts the next one with a fresh budget, see
     * {@link RetryPolicy}. Without a policy, a burst runs up to 12 rounds over
     * the known endpoints, 5 seconds apart.
     *
     * @param retryPolicy the retry policy
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder retryPolicy(RetryPolicy retryPolicy) {
        this.retryPolicy = retryPolicy;
        return this;
    }

    /**
     * Sets the number of event loop threads in the group that the client creates for itself.
     *
     * <p>The client drives a single channel, so the default of 1 is enough. If
     * {@link #eventLoopGroup(IoEventLoopGroup)} is set, the client ignores this value.
     *
     * @param ioThreads the event loop thread count, at least 1
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder ioThreads(int ioThreads) {
        this.ioThreads = ioThreads;
        return this;
    }

    /**
     * Sets a caller-owned event loop group shared across clients.
     *
     * <p>The client pins its channel to one loop of the group and never shuts the group down.
     * After every client on the group is closed, the caller shuts the group down. The group
     * must drive NIO channels, for example
     * {@code new MultiThreadIoEventLoopGroup(threads, NioIoHandler.newFactory())}.
     * Do not block in a completion callback. Callbacks run on the group's loops, so a
     * blocked callback stalls every client that shares the group.
     *
     * @param eventLoopGroup the group to register the client's channel on
     * @return this builder
     * @throws IggyInvalidArgumentException if the group is null
     */
    public AsyncIggyTcpClientBuilder eventLoopGroup(IoEventLoopGroup eventLoopGroup) {
        if (eventLoopGroup == null) {
            throw new IggyInvalidArgumentException("EventLoopGroup cannot be null");
        }
        this.eventLoopGroup = eventLoopGroup;
        return this;
    }

    /**
     * Sets how long a close waits for new tasks before it stops the event loop group that the client created for
     * itself. Netty runs every task that arrives in this period, and each such task starts the period again, so the
     * close of an idle client takes at least this long.
     *
     * <p>If this value is not set, the client reads the {@code iggy.tcp.shutdownQuietPeriodMillis} system property,
     * in milliseconds. Without the property, the Netty default of 2 seconds applies. The value has no effect on a
     * group supplied through {@link #eventLoopGroup(IoEventLoopGroup)}.
     *
     * @param shutdownQuietPeriod the quiet period, zero or more
     * @return this builder
     */
    public AsyncIggyTcpClientBuilder shutdownQuietPeriod(Duration shutdownQuietPeriod) {
        this.shutdownQuietPeriod = shutdownQuietPeriod;
        return this;
    }

    /**
     * Sets the longest time that a close waits for the event loop group that the client created for itself to
     * stop, even when tasks keep arriving in the quiet period. It cannot be shorter than the quiet period.
     *
     * <p>If this value is not set, the client reads the {@code iggy.tcp.shutdownTimeoutMillis} system property, in
     * milliseconds. Without the property, the Netty default of 15 seconds applies. The value has no effect on a group
     * supplied through {@link #eventLoopGroup(IoEventLoopGroup)}.
     *
     * @param shutdownTimeout the shutdown timeout, zero or more
     * @return this builder
     * @see #shutdownQuietPeriod(Duration)
     */
    public AsyncIggyTcpClientBuilder shutdownTimeout(Duration shutdownTimeout) {
        this.shutdownTimeout = shutdownTimeout;
        return this;
    }

    /**
     * Bounds active and retained mutations; defaults are {@value ConsensusSession#DEFAULT_MAX_PENDING_OPERATIONS}
     * operations and {@value ConsensusSession#DEFAULT_MAX_PENDING_OPERATION_BYTES} bytes (64 MiB). The count also
     * bounds the proved replay outcomes that the client keeps for later resolves.
     */
    public AsyncIggyTcpClientBuilder pendingOperations(int count, long bytes) {
        if (count <= 0 || bytes <= 0) {
            throw new IggyInvalidArgumentException("Pending operation limits must be positive");
        }
        maxPendingOperations = count;
        maxPendingOperationBytes = bytes;
        return this;
    }

    /** The pending operation count that {@link #build()} applies, for tests in this package. */
    int maxPendingOperations() {
        return maxPendingOperations;
    }

    /** The pending operation bytes that {@link #build()} applies, for tests in this package. */
    long maxPendingOperationBytes() {
        return maxPendingOperationBytes;
    }

    /**
     * Builds and returns a configured AsyncIggyTcpClient instance.
     * Note: You still need to call {@link AsyncIggyTcpClient#connect()} on the returned client.
     *
     * @return a new AsyncIggyTcpClient instance
     * @throws IggyInvalidArgumentException if the host is null or empty, if the port is not positive, or if a
     *     setting or its system property is invalid
     */
    public AsyncIggyTcpClient build() {
        validateHost();
        validatePort();
        validateConnectionTimeout();
        validateAcquireTimeout();
        validateRequestTimeout();
        validateHeartbeatInterval();
        validateMaxVsrFrameSize();
        validateIoThreads();
        validateEventLoopGroup();
        validateClientRack();
        EventLoopShutdown eventLoopShutdown = EventLoopShutdown.resolve(shutdownQuietPeriod, shutdownTimeout);

        AsyncIggyTcpClient client = new AsyncIggyTcpClient(
                host,
                port,
                username,
                password,
                connectionTimeout,
                acquireTimeout,
                requestTimeout,
                heartbeatInterval,
                (int) maxVsrFrameSize,
                retryPolicy,
                enableTls,
                Optional.ofNullable(tlsCertificate),
                Optional.ofNullable(eventLoopGroup),
                ioThreads,
                eventLoopShutdown);
        client.configurePendingOperations(maxPendingOperations, maxPendingOperationBytes);
        client.configureClientRack(clientRack);
        return client;
    }

    private void validateHost() {
        if (host == null || host.isEmpty()) {
            throw new IggyInvalidArgumentException("Host cannot be null or empty");
        }
    }

    private void validatePort() {
        if (port == null || port <= 0) {
            throw new IggyInvalidArgumentException("Port must be a positive integer");
        }
    }

    private void validateConnectionTimeout() {
        if (connectionTimeout == null) {
            return;
        }
        if (connectionTimeout.equals(Duration.ZERO) || connectionTimeout.isNegative()) {
            throw new IggyInvalidArgumentException("ConnectionTimeout Cannot be 0 or Negative");
        }
        if (connectionTimeout.toMillis() > ((long) Integer.MAX_VALUE)) {
            throw new IggyInvalidArgumentException(
                    String.format("ConnectionTimeout Cannot be greater than %d", Integer.MAX_VALUE));
        }
    }

    private void validateAcquireTimeout() {
        if (acquireTimeout != null && (acquireTimeout.equals(Duration.ZERO) || acquireTimeout.isNegative())) {
            throw new IggyInvalidArgumentException("AcquireTimeout Cannot be 0 or Negative");
        }
    }

    private void validateRequestTimeout() {
        if (requestTimeout != null && (requestTimeout.equals(Duration.ZERO) || requestTimeout.isNegative())) {
            throw new IggyInvalidArgumentException("RequestTimeout Cannot be 0 or Negative");
        }
    }

    private void validateHeartbeatInterval() {
        if (heartbeatInterval == null || heartbeatInterval.isZero() || heartbeatInterval.isNegative()) {
            throw new IggyInvalidArgumentException("HeartbeatInterval Cannot be null, 0 or Negative");
        }
    }

    private void validateClientRack() {
        if (clientRack != null && clientRack.isBlank()) {
            throw new IggyInvalidArgumentException("ClientRack cannot be blank");
        }
    }

    private void validateMaxVsrFrameSize() {
        if (maxVsrFrameSize < MIN_MAX_VSR_FRAME_SIZE || maxVsrFrameSize > Integer.MAX_VALUE) {
            throw new IggyInvalidArgumentException("MaxVsrFrameSize must be between " + MIN_MAX_VSR_FRAME_SIZE + " and "
                    + Integer.MAX_VALUE + " bytes, so a reply holds the largest message");
        }
    }

    private void validateIoThreads() {
        if (eventLoopGroup != null) {
            return;
        }
        if (ioThreads < 1) {
            throw new IggyInvalidArgumentException("IoThreads must be at least 1");
        }
    }

    private void validateEventLoopGroup() {
        if (eventLoopGroup == null) {
            return;
        }
        for (EventExecutor executor : eventLoopGroup) {
            if (!(executor instanceof IoEventLoop loop) || !loop.isCompatible(NioIoHandle.class)) {
                throw new IggyInvalidArgumentException(
                        "EventLoopGroup must drive NIO channels, for example MultiThreadIoEventLoopGroup with NioIoHandler");
            }
        }
        if (eventLoopGroup.isShuttingDown()) {
            throw new IggyInvalidArgumentException("EventLoopGroup shutdown already started");
        }
    }

    /**
     * Builds, connects, and logs in using the provided credentials.
     * This is a convenience method equivalent to calling {@code build()}, {@code connect()},
     * and {@code login()}.
     *
     * @return a CompletableFuture that completes with the connected and logged in client
     * @throws IggyMissingCredentialsException if no credentials were provided
     * @throws IggyInvalidArgumentException if the host is null or empty, or if the port is not positive
     */
    public CompletableFuture<AsyncIggyTcpClient> buildAndLogin() {
        if (username == null || password == null) {
            throw new IggyMissingCredentialsException(
                    "Credentials must be provided to use buildAndLogin(). Use credentials(username, password).");
        }
        AsyncIggyTcpClient client = build();
        return client.connect()
                .thenCompose(v -> client.login())
                .thenApply(v -> client)
                .handle((result, ex) -> {
                    if (ex == null) {
                        return CompletableFuture.completedFuture(result);
                    }
                    return client.close().<AsyncIggyTcpClient>handle((ignored, closeEx) -> {
                        if (closeEx != null) {
                            ex.addSuppressed(closeEx);
                        }
                        throw (RuntimeException) ex;
                    });
                })
                .thenCompose(Function.identity());
    }
}
