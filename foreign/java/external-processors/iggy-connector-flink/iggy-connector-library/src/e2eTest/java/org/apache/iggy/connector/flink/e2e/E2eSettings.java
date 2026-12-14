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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * What a run needs from outside: the server binary, the Flink distribution, the Java that runs Flink, the jars that
 * Gradle built, and a fresh directory for the run's data and logs.
 */
record E2eSettings(Path serverBinary, Path flinkHome, Path javaHome, Path connectorJar, Path jobJar, Path runDir) {

    /** The settings, or empty with the reason when the server binary or the Flink distribution is not given. */
    static Optional<E2eSettings> fromEnvironment(List<String> missing) {
        String serverBinary = System.getenv("IGGY_SERVER_BINARY");
        String flinkHome = System.getenv("FLINK_HOME");
        List<String> absent = new ArrayList<>();
        if (serverBinary == null || serverBinary.isBlank()) {
            absent.add("IGGY_SERVER_BINARY");
        }
        if (flinkHome == null || flinkHome.isBlank()) {
            absent.add("FLINK_HOME");
        }
        if (!absent.isEmpty()) {
            missing.addAll(absent);
            return Optional.empty();
        }
        String javaHome = Optional.ofNullable(System.getenv("IGGY_E2E_JAVA_HOME"))
                .filter(value -> !value.isBlank())
                .orElse(System.getProperty("java.home"));
        Path runRoot = Path.of(System.getProperty("iggy.e2e.runRoot", "build/e2e-runs"));
        Path runDir = runRoot.resolve(LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")));
        try {
            Files.createDirectories(runDir);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return Optional.of(new E2eSettings(
                Path.of(serverBinary).toAbsolutePath(),
                Path.of(flinkHome).toAbsolutePath(),
                Path.of(javaHome).toAbsolutePath(),
                Path.of(System.getProperty("iggy.e2e.connectorJar")),
                Path.of(System.getProperty("iggy.e2e.jobJar")),
                runDir.toAbsolutePath()));
    }

    /** A TCP port that is free now on the loopback address. */
    static int freePort() {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
