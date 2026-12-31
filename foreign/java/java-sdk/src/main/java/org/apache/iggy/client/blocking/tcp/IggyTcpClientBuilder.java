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

package org.apache.iggy.client.blocking.tcp;

import io.netty.channel.IoEventLoopGroup;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClient;
import org.apache.iggy.client.async.tcp.AsyncIggyTcpClientBuilder;
import org.apache.iggy.config.RetryPolicy;
import org.apache.iggy.config.TcpConnectionString;
import org.apache.iggy.exception.IggyMissingCredentialsException;

import java.io.File;
import java.time.Duration;

/**
 * Builder for creating configured IggyTcpClient instances.
 *
 * <p>Example usage:
 * <pre>{@code
 * // Basic usage with explicit connect and login
 * var client = IggyTcpClient.builder()
 *     .host("localhost")
 *     .port(8090)
 *     .build();
 * client.connect();
 * client.users().login("iggy", "iggy");
 *
 * // Convenience method with auto-login
 * var client = IggyTcpClient.builder()
 *     .host("localhost")
 *     .port(8090)
 *     .credentials("iggy", "iggy")
 *     .buildAndLogin();
 *
 * // With TLS enabled
 * var client = IggyTcpClient.builder()
 *     .host("iggy-server.example.com")
 *     .port(8090)
 *     .enableTls()
 *     .credentials("admin", "secret")
 *     .buildAndLogin();
 * }</pre>
 *
 * @see IggyTcpClient#builder()
 */
public final class IggyTcpClientBuilder {

    private final AsyncIggyTcpClientBuilder asyncBuilder = new AsyncIggyTcpClientBuilder();
    private String username;
    private String password;

    IggyTcpClientBuilder() {}

    /**
     * Sets the host address for the Iggy server.
     *
     * @param host the host address
     * @return this builder
     */
    public IggyTcpClientBuilder host(String host) {
        asyncBuilder.host(host);
        return this;
    }

    /**
     * Sets the port for the Iggy server.
     *
     * @param port the port number
     * @return this builder
     */
    public IggyTcpClientBuilder port(Integer port) {
        asyncBuilder.port(port);
        return this;
    }

    /**
     * Sets the credentials for authentication.
     * These credentials are stored and can be used with {@link IggyTcpClient#login()}.
     *
     * @param username the username
     * @param password the password
     * @return this builder
     */
    public IggyTcpClientBuilder credentials(String username, String password) {
        this.username = username;
        this.password = password;
        asyncBuilder.credentials(username, password);
        return this;
    }

    /**
     * Sets the connection timeout.
     *
     * @param connectionTimeout the connection timeout duration
     * @return this builder
     */
    public IggyTcpClientBuilder connectionTimeout(Duration connectionTimeout) {
        asyncBuilder.connectionTimeout(connectionTimeout);
        return this;
    }

    /**
     * Sets the request timeout.
     *
     * @param requestTimeout the request timeout duration
     * @return this builder
     */
    public IggyTcpClientBuilder requestTimeout(Duration requestTimeout) {
        asyncBuilder.requestTimeout(requestTimeout);
        return this;
    }

    /**
     * Sets the retry policy for the redials after a connection loss, see
     * {@link AsyncIggyTcpClientBuilder#retryPolicy(RetryPolicy)}.
     *
     * @param retryPolicy the retry policy to use
     * @return this builder
     */
    public IggyTcpClientBuilder retryPolicy(RetryPolicy retryPolicy) {
        asyncBuilder.retryPolicy(retryPolicy);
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
    public IggyTcpClientBuilder ioThreads(int ioThreads) {
        asyncBuilder.ioThreads(ioThreads);
        return this;
    }

    /**
     * Sets a caller-owned event loop group shared across clients.
     *
     * <p>The client registers its channel on the group and never shuts the group down.
     * After every client on the group is closed, the caller shuts the group down. The group
     * must drive NIO channels.
     *
     * @param eventLoopGroup the group to register the client's channel on
     * @return this builder
     * @throws org.apache.iggy.exception.IggyInvalidArgumentException if the group is null
     */
    public IggyTcpClientBuilder eventLoopGroup(IoEventLoopGroup eventLoopGroup) {
        asyncBuilder.eventLoopGroup(eventLoopGroup);
        return this;
    }

    /**
     * Sets how long a close waits for new tasks before it stops the event loop group that the client created for
     * itself, see {@link AsyncIggyTcpClientBuilder#shutdownQuietPeriod(Duration)}.
     *
     * @param shutdownQuietPeriod the quiet period, zero or more
     * @return this builder
     */
    public IggyTcpClientBuilder shutdownQuietPeriod(Duration shutdownQuietPeriod) {
        asyncBuilder.shutdownQuietPeriod(shutdownQuietPeriod);
        return this;
    }

    /**
     * Sets the longest time that a close waits for the event loop group that the client created for itself to
     * stop, see {@link AsyncIggyTcpClientBuilder#shutdownTimeout(Duration)}.
     *
     * @param shutdownTimeout the shutdown timeout, zero or more
     * @return this builder
     */
    public IggyTcpClientBuilder shutdownTimeout(Duration shutdownTimeout) {
        asyncBuilder.shutdownTimeout(shutdownTimeout);
        return this;
    }

    /**
     * Enables or disables TLS for the TCP connection.
     *
     * @param enableTls whether to enable TLS
     * @return this builder
     */
    public IggyTcpClientBuilder tls(boolean enableTls) {
        asyncBuilder.tls(enableTls);
        return this;
    }

    /**
     * Enables TLS for the TCP connection.
     *
     * @return this builder
     */
    public IggyTcpClientBuilder enableTls() {
        asyncBuilder.enableTls();
        return this;
    }

    /**
     * Sets a custom trusted certificate (PEM file) to validate the server certificate.
     *
     * @param tlsCertificate the PEM file containing the certificate or CA chain
     * @return this builder
     */
    public IggyTcpClientBuilder tlsCertificate(File tlsCertificate) {
        asyncBuilder.tlsCertificate(tlsCertificate);
        return this;
    }

    /**
     * Sets a custom trusted certificate (PEM file path) to validate the server certificate.
     *
     * @param tlsCertificatePath the PEM file path containing the certificate or CA chain
     * @return this builder
     */
    public IggyTcpClientBuilder tlsCertificate(String tlsCertificatePath) {
        asyncBuilder.tlsCertificate(tlsCertificatePath);
        return this;
    }

    /**
     * Bounds active and retained mutations; admission waits within each call's deadline. The count also bounds
     * the proved replay outcomes that the client keeps for later resolves.
     */
    public IggyTcpClientBuilder pendingOperations(int count, long bytes) {
        asyncBuilder.pendingOperations(count, bytes);
        return this;
    }

    /**
     * Sets the rack, or zone, of the client, as {@link AsyncIggyTcpClientBuilder#clientRack(String)} describes. A fetch
     * of a consumer that stores no offset and starts at no stored offset reads in this rack, while {@code pollMessages}
     * and every read of a consumer group stay on the primary. A blank rack is refused.
     *
     * @param clientRack the rack of the client, or null for none
     * @return this builder
     */
    public IggyTcpClientBuilder clientRack(String clientRack) {
        asyncBuilder.clientRack(clientRack);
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
     * @throws org.apache.iggy.exception.IggyInvalidArgumentException if the connection string is invalid
     * @see TcpConnectionString
     */
    public IggyTcpClientBuilder fromConnectionString(String connectionString) {
        TcpConnectionString parsed = TcpConnectionString.parse(connectionString);
        asyncBuilder.fromConnectionString(connectionString);
        this.username = parsed.username();
        this.password = parsed.password();
        return this;
    }

    /**
     * Builds and returns a configured IggyTcpClient instance.
     * Note: You still need to call {@link IggyTcpClient#connect()} on the returned client.
     *
     * @return a new IggyTcpClient instance
     * @throws org.apache.iggy.exception.IggyInvalidArgumentException if the host is null or empty, or if the port is not positive
     */
    public IggyTcpClient build() {
        AsyncIggyTcpClient asyncClient = asyncBuilder.build();
        return new IggyTcpClient(asyncClient);
    }

    /**
     * Builds, connects, and logs in using the provided credentials.
     * This is a convenience method equivalent to calling {@code build()}, {@code connect()},
     * and {@code login()}.
     *
     * @return a new IggyTcpClient instance that is connected and logged in
     * @throws IggyMissingCredentialsException if no credentials were provided
     * @throws org.apache.iggy.exception.IggyInvalidArgumentException if the host is null or empty, or if the port is not positive
     */
    public IggyTcpClient buildAndLogin() {
        if (username == null || password == null) {
            throw new IggyMissingCredentialsException(
                    "Credentials must be provided to use buildAndLogin(). Use credentials(username, password).");
        }
        IggyTcpClient client = build();
        try {
            client.connect();
            client.login();
            return client;
        } catch (RuntimeException e) {
            try {
                client.close();
            } catch (RuntimeException closeEx) {
                e.addSuppressed(closeEx);
            }
            throw e;
        }
    }
}
