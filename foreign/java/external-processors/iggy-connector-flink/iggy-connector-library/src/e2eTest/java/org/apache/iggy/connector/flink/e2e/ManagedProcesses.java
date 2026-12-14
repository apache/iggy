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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * The processes that a run started, stopped by their own PIDs when the run ends, also when it fails. A shutdown hook
 * kills the ones still alive if the test JVM exits first.
 */
final class ManagedProcesses implements AutoCloseable {

    private static final Duration STOP_GRACE = Duration.ofSeconds(15);

    private final List<ManagedProcess> processes = new ArrayList<>();
    private final Thread shutdownHook = new Thread(this::killAll, "e2e-process-reaper");

    ManagedProcesses() {
        Runtime.getRuntime().addShutdownHook(shutdownHook);
    }

    /** Starts {@code builder} with its output and errors in {@code log}. */
    synchronized ManagedProcess start(String name, ProcessBuilder builder, Path log) {
        try {
            Files.createDirectories(log.getParent());
            builder.redirectErrorStream(true);
            builder.redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
            ManagedProcess process = new ManagedProcess(name, builder.start(), log);
            processes.add(process);
            System.out.printf("[e2e] started %s, pid %d, log %s%n", name, process.pid(), log);
            return process;
        } catch (IOException e) {
            throw new UncheckedIOException("cannot start " + name, e);
        }
    }

    /**
     * Runs a client command to its end and returns its output. A command that outlives {@code timeout} is killed.
     */
    String run(String name, ProcessBuilder builder, Path log, Duration timeout) {
        ManagedProcess process = start(name, builder, log);
        try {
            if (!process.process().waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                process.kill();
                throw new IllegalStateException(name + " did not finish within " + timeout + ":\n" + process.tail());
            }
            String output = Files.readString(log, StandardCharsets.UTF_8);
            if (process.process().exitValue() != 0) {
                throw new IllegalStateException(
                        name + " exited with " + process.process().exitValue() + ":\n" + process.tail());
            }
            return output;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            process.kill();
            throw new IllegalStateException("interrupted while " + name + " ran", e);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Stops every process in the reverse order of their start. */
    @Override
    public synchronized void close() {
        for (int i = processes.size() - 1; i >= 0; i--) {
            processes.get(i).stop(STOP_GRACE);
        }
        processes.clear();
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException e) {
            // The JVM is already shutting down and runs the hook itself.
        }
    }

    private synchronized void killAll() {
        processes.forEach(ManagedProcess::kill);
    }

    /** A process of the run with the file that holds its output. */
    record ManagedProcess(String name, Process process, Path log) {

        long pid() {
            return process.pid();
        }

        boolean isAlive() {
            return process.isAlive();
        }

        /** Sends SIGTERM and SIGKILL after {@code grace}. */
        void stop(Duration grace) {
            if (!process.isAlive()) {
                return;
            }
            process.destroy();
            try {
                if (!process.waitFor(grace.toMillis(), TimeUnit.MILLISECONDS)) {
                    kill();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                kill();
            }
            System.out.printf("[e2e] stopped %s, pid %d%n", name, pid());
        }

        /** Sends SIGKILL and waits for the process to go. */
        void kill() {
            if (!process.isAlive()) {
                return;
            }
            process.destroyForcibly();
            try {
                process.waitFor(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        /** The last lines of the log, for failure messages. */
        String tail() {
            try {
                List<String> lines = Files.readAllLines(log, StandardCharsets.UTF_8);
                return String.join("\n", lines.subList(Math.max(0, lines.size() - 40), lines.size()));
            } catch (IOException e) {
                return "(no log: " + e.getMessage() + ")";
            }
        }
    }
}
