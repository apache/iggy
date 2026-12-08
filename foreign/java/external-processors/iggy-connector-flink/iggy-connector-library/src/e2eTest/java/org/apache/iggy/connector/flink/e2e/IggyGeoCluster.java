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

package org.apache.iggy.connector.flink.e2e;

import org.apache.iggy.client.blocking.tcp.IggyTcpClient;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;

/**
 * One single-node Iggy cluster with geo topics on an {@code fs} bucket, reading the bucket of its one peer, configured
 * as the integration harness configures a geo cluster pair on one host.
 */
final class IggyGeoCluster {

    static final String USERNAME = "iggy";
    static final String PASSWORD = "iggy";

    private static final Duration START_TIMEOUT = Duration.ofSeconds(60);

    private final String origin;
    private final String peerOrigin;
    private final int tcpPort;
    private final ManagedProcesses.ManagedProcess process;

    private IggyGeoCluster(String origin, String peerOrigin, int tcpPort, ManagedProcesses.ManagedProcess process) {
        this.origin = origin;
        this.peerOrigin = peerOrigin;
        this.tcpPort = tcpPort;
        this.process = process;
    }

    /**
     * Starts the server of {@code origin} in {@code dir}, writing to its bucket there and reading {@code peerBucket},
     * and waits until root can log in.
     */
    static IggyGeoCluster start(
            ManagedProcesses processes,
            Path serverBinary,
            Path dir,
            String origin,
            String peerOrigin,
            Path peerBucket,
            String cpuAllocation) {
        int tcpPort = E2eSettings.freePort();
        Path ownBucket = bucket(dir);
        ProcessBuilder builder = new ProcessBuilder(serverBinary.toString(), "--with-default-root-credentials");
        builder.directory(dir.toFile());
        Map<String, String> env = builder.environment();
        // The server refuses IGGY_ variables that name no setting, and the run must not take the caller's settings.
        env.keySet().removeIf(key -> key.startsWith("IGGY_"));
        env.put("NO_COLOR", "1");
        env.put("IGGY_PATH", dir.resolve("data").toString());
        env.put("IGGY_TCP_ADDRESS", "127.0.0.1:" + tcpPort);
        env.put("IGGY_HTTP_ENABLED", "false");
        env.put("IGGY_QUIC_ENABLED", "false");
        env.put("IGGY_WEBSOCKET_ENABLED", "false");
        env.put("IGGY_SHARDING_CPU_ALLOCATION", cpuAllocation);
        env.put("IGGY_SHARDING_PIN_CORES", "false");
        env.put("IGGY_SHARD_RUNTIME_CAPACITY", "256");
        env.put("IGGY_GEO_ORIGIN", origin);
        env.put("IGGY_GEO_TOMBSTONE_GRACE", "2s");
        env.put("IGGY_TIERED_STORAGE_BACKEND", "fs");
        env.put("IGGY_TIERED_STORAGE_PATH", ownBucket.toString());
        env.put("IGGY_GEO_PEERS_0_ORIGIN", peerOrigin);
        env.put("IGGY_GEO_PEERS_0_BACKEND", "fs");
        env.put("IGGY_GEO_PEERS_0_PATH", peerBucket.toString());
        // The intervals of the Rust geo consumer tests: a shadow serves a message seconds after its send, and a
        // stored position reaches the peer within a second.
        env.put("IGGY_DATA_MAINTENANCE_MESSAGES_INTERVAL", "100ms");
        env.put("IGGY_GEO_POSITIONS_PUBLISH_INTERVAL", "250ms");
        env.put("IGGY_GEO_POSITIONS_POLL_INTERVAL", "250ms");
        env.put("IGGY_SHARDING_RECONCILE_PERIODIC_INTERVAL", "250ms");
        env.put("IGGY_GEO_MANIFEST_POLL_INTERVAL", "1s");
        env.put("IGGY_GEO_LONG_TERM_REWRITE_MAX_INTERVAL", "1s");
        try {
            Files.createDirectories(dir.resolve("data"));
            Files.createDirectories(ownBucket);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        ManagedProcesses.ManagedProcess process =
                processes.start("iggy-server " + origin, builder, dir.resolve("server.log"));
        IggyGeoCluster cluster = new IggyGeoCluster(origin, peerOrigin, tcpPort, process);
        cluster.awaitLogin();
        return cluster;
    }

    /** The bucket of the cluster that runs in {@code dir}. */
    static Path bucket(Path dir) {
        return dir.resolve("bucket");
    }

    String origin() {
        return origin;
    }

    /** The address that the connector takes, {@code host:port}. */
    String address() {
        return "127.0.0.1:" + tcpPort;
    }

    /** The stream in which this cluster serves the geo topics of the peer's stream {@code stream}. */
    String shadowStream(String stream) {
        return "__shadow_" + peerOrigin + "_" + stream;
    }

    long pid() {
        return process.pid();
    }

    /** A new client logged in as root. The caller closes it. */
    IggyTcpClient client() {
        return IggyTcpClient.builder()
                .host("127.0.0.1")
                .port(tcpPort)
                .credentials(USERNAME, PASSWORD)
                .requestTimeout(Duration.ofSeconds(30))
                .buildAndLogin();
    }

    private void awaitLogin() {
        Instant deadline = Instant.now().plus(START_TIMEOUT);
        RuntimeException last = null;
        while (Instant.now().isBefore(deadline)) {
            if (!process.isAlive()) {
                throw new IllegalStateException("iggy-server " + origin + " exited:\n" + process.tail());
            }
            try (IggyTcpClient client = client()) {
                client.system().ping();
                return;
            } catch (RuntimeException e) {
                last = e;
            }
            Waits.pause(Duration.ofMillis(250));
        }
        throw new IllegalStateException(
                "iggy-server " + origin + " took no login within " + START_TIMEOUT + ":\n" + process.tail(), last);
    }
}
