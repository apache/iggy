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

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * A standalone Flink cluster run from the binary distribution: one JobManager and TaskManagers, each a foreground JVM
 * whose PID the run holds. The distribution stays as it was extracted: the run has its own configuration directory and
 * its own lib/ directory, which links the distribution's jars and holds the connector.
 */
final class FlinkCluster {

    static final int SLOTS_PER_TASK_MANAGER = 2;

    private static final Duration START_TIMEOUT = Duration.ofSeconds(90);
    private static final Duration CLIENT_TIMEOUT = Duration.ofMinutes(3);
    private static final Pattern SQL_JOB_ID = Pattern.compile("Job ID: ([0-9a-f]{32})");
    private static final Pattern CLI_JOB_ID = Pattern.compile("JobID ([0-9a-f]{32})");
    private static final JsonMapper JSON = JsonMapper.builder().build();
    // What the REST API names the TaskManager of a subtask that is not deployed.
    private static final String UNASSIGNED = "(unassigned)";

    private final ManagedProcesses processes;
    private final Path flinkHome;
    private final Path javaHome;
    private final Path runDir;
    private final Path confDir;
    private final Path libDir;
    private final int restPort;
    private final HttpClient http =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final Map<String, ManagedProcesses.ManagedProcess> taskManagers = new LinkedHashMap<>();
    private int nextTaskManager = 1;
    private int nextClient = 1;

    private FlinkCluster(ManagedProcesses processes, Path flinkHome, Path javaHome, Path runDir, int restPort) {
        this.processes = processes;
        this.flinkHome = flinkHome;
        this.javaHome = javaHome;
        this.runDir = runDir;
        this.confDir = runDir.resolve("conf");
        this.libDir = runDir.resolve("lib");
        this.restPort = restPort;
    }

    /** Starts a JobManager and {@code taskManagers} TaskManagers, and waits until all of them registered. */
    static FlinkCluster start(
            ManagedProcesses processes,
            Path flinkHome,
            Path javaHome,
            Path connectorJar,
            Path runDir,
            int taskManagers) {
        FlinkCluster cluster = new FlinkCluster(processes, flinkHome, javaHome, runDir, E2eSettings.freePort());
        cluster.prepare(connectorJar);
        ManagedProcesses.ManagedProcess jobManager = processes.start(
                "flink jobmanager",
                cluster.script("jobmanager.sh", "start-foreground"),
                runDir.resolve("jobmanager.log"));
        Waits.until(
                "the Flink REST endpoint",
                START_TIMEOUT,
                () -> jobManager.isAlive() && cluster.tryGet("/overview") != null,
                () -> jobManager.isAlive() ? "no answer" : "the JobManager exited:\n" + jobManager.tail());
        for (int i = 0; i < taskManagers; i++) {
            cluster.startTaskManager();
        }
        cluster.awaitTaskManagers(taskManagers);
        return cluster;
    }

    /** Starts one more TaskManager, named {@code tm-<n>}, and returns its name. */
    String startTaskManager() {
        String name = "tm-" + nextTaskManager++;
        ProcessBuilder builder = script("taskmanager.sh", "start-foreground", "-D", "taskmanager.resource-id=" + name);
        taskManagers.put(name, processes.start("flink " + name, builder, runDir.resolve(name + ".log")));
        return name;
    }

    /** Waits until {@code count} TaskManagers are registered with the JobManager. */
    void awaitTaskManagers(int count) {
        Waits.until(
                count + " registered TaskManagers",
                START_TIMEOUT,
                () -> registeredTaskManagers().size() == count,
                () -> "registered: " + registeredTaskManagers());
    }

    /** Kills the TaskManager {@code name} with SIGKILL and returns its PID. */
    long killTaskManager(String name) {
        ManagedProcesses.ManagedProcess taskManager = taskManagers.remove(name);
        long pid = taskManager.pid();
        taskManager.kill();
        return pid;
    }

    long taskManagerPid(String name) {
        return taskManagers.get(name).pid();
    }

    /** Runs {@code sql} with the SQL client and returns the id of the job that its INSERT submitted. */
    String submitSql(String name, String sql) {
        Path file = runDir.resolve("sql").resolve(name + ".sql");
        write(file, sql);
        String output = processes.run(
                "sql-client " + name,
                script("sql-client.sh", "-f", file.toString()),
                runDir.resolve("sql").resolve(name + ".log"),
                CLIENT_TIMEOUT);
        return jobId(SQL_JOB_ID, output, "sql-client " + name);
    }

    /** Submits the job {@code mainClass} of {@code jar} detached with {@code flink run}, and returns its id. */
    String submitJar(Path jar, String mainClass, List<String> args) {
        List<String> command = new ArrayList<>(List.of("run", "-d", "-c", mainClass, jar.toString()));
        command.addAll(args);
        String name = "flink-run-" + nextClient++;
        String output = processes.run(
                name, script("flink", command.toArray(String[]::new)), runDir.resolve(name + ".log"), CLIENT_TIMEOUT);
        return jobId(CLI_JOB_ID, output, name);
    }

    String jobState(String jobId) {
        return get("/jobs/" + jobId).path("state").asString();
    }

    void awaitJobState(String jobId, String state, Duration timeout) {
        Waits.until(
                "job " + jobId + " " + state,
                timeout,
                () -> state.equals(jobState(jobId)),
                () -> "state " + jobState(jobId) + ", exceptions " + get("/jobs/" + jobId + "/exceptions"));
    }

    /** Cancels the job and waits until it is canceled. */
    void cancel(String jobId) {
        send(HttpRequest.newBuilder(uri("/jobs/" + jobId + "?mode=cancel"))
                .method("PATCH", HttpRequest.BodyPublishers.noBody())
                .build());
        awaitJobState(jobId, "CANCELED", Duration.ofSeconds(60));
    }

    long completedCheckpoints(String jobId) {
        return get("/jobs/" + jobId + "/checkpoints")
                .path("counts")
                .path("completed")
                .asLong();
    }

    /** The id of the checkpoint that the job restored last, or -1 when it restored none. */
    long restoredCheckpoint(String jobId) {
        JsonNode restored =
                get("/jobs/" + jobId + "/checkpoints").path("latest").path("restored");
        return restored.isMissingNode() || restored.isNull()
                ? -1
                : restored.path("id").asLong(-1);
    }

    /** The failures that the job recovered from or failed with, as Flink lists them. */
    List<String> exceptions(String jobId) {
        List<String> messages = new ArrayList<>();
        for (JsonNode entry :
                get("/jobs/" + jobId + "/exceptions").path("exceptionHistory").path("entries")) {
            messages.add(entry.path("exceptionName").asString() + " on "
                    + entry.path("taskManagerId").asString());
        }
        return messages;
    }

    /**
     * The TaskManagers that run the subtasks of the job's vertices whose name matches {@code vertex}, as each
     * subtask's TaskManager id. Waits until each of those subtasks has a TaskManager, since a job is RUNNING before
     * its subtasks are deployed.
     */
    Set<String> taskManagersOf(String jobId, Predicate<String> vertex) {
        Set<String> found = new TreeSet<>();
        Waits.until(
                "the subtasks of job " + jobId + " on TaskManagers",
                START_TIMEOUT,
                () -> {
                    found.clear();
                    found.addAll(subtaskTaskManagers(jobId, vertex));
                    return !found.isEmpty() && !found.contains(UNASSIGNED);
                },
                () -> "found " + found);
        return found;
    }

    private Set<String> subtaskTaskManagers(String jobId, Predicate<String> vertex) {
        Set<String> found = new TreeSet<>();
        for (JsonNode node : get("/jobs/" + jobId).path("vertices")) {
            if (!vertex.test(node.path("name").asString())) {
                continue;
            }
            JsonNode details =
                    get("/jobs/" + jobId + "/vertices/" + node.path("id").asString());
            for (JsonNode subtask : details.path("subtasks")) {
                found.add(subtask.path("taskmanager-id").asString(UNASSIGNED));
            }
        }
        return found;
    }

    /** The names of the job's vertices. */
    List<String> vertexNames(String jobId) {
        List<String> names = new ArrayList<>();
        get("/jobs/" + jobId)
                .path("vertices")
                .forEach(node -> names.add(node.path("name").asString()));
        return names;
    }

    Set<String> registeredTaskManagers() {
        Set<String> ids = new TreeSet<>();
        JsonNode overview = tryGet("/taskmanagers");
        if (overview != null) {
            overview.path("taskmanagers")
                    .forEach(node -> ids.add(node.path("id").asString()));
        }
        return ids;
    }

    Map<String, Long> taskManagerPids() {
        Map<String, Long> pids = new LinkedHashMap<>();
        taskManagers.forEach((name, process) -> pids.put(name, process.pid()));
        return pids;
    }

    JsonNode get(String path) {
        HttpResponse<String> response =
                send(HttpRequest.newBuilder(uri(path)).GET().build());
        if (response.statusCode() != 200) {
            throw new IllegalStateException(
                    "GET " + path + " answered " + response.statusCode() + ": " + response.body());
        }
        return JSON.readTree(response.body());
    }

    private JsonNode tryGet(String path) {
        try {
            return get(path);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private HttpResponse<String> send(HttpRequest request) {
        try {
            return http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private URI uri(String path) {
        return URI.create("http://127.0.0.1:" + restPort + path);
    }

    private ProcessBuilder script(String script, String... args) {
        List<String> command = new ArrayList<>();
        command.add(flinkHome.resolve("bin").resolve(script).toString());
        command.addAll(List.of(args));
        ProcessBuilder builder = new ProcessBuilder(command);
        builder.directory(runDir.toFile());
        Map<String, String> env = builder.environment();
        env.keySet().removeIf(key -> key.startsWith("FLINK_") || key.startsWith("HADOOP_"));
        env.put("JAVA_HOME", javaHome.toString());
        env.put("FLINK_CONF_DIR", confDir.toString());
        env.put("FLINK_LIB_DIR", libDir.toString());
        env.put("FLINK_LOG_DIR", runDir.resolve("flink-log").toString());
        env.put("FLINK_PID_DIR", runDir.resolve("flink-pid").toString());
        return builder;
    }

    /** Writes the run's configuration and lib/ directory. */
    private void prepare(Path connectorJar) {
        try {
            Files.createDirectories(confDir);
            Files.createDirectories(libDir);
            Files.createDirectories(runDir.resolve("flink-log"));
            Files.createDirectories(runDir.resolve("flink-pid"));
            Files.createDirectories(runDir.resolve("tmp"));
            Path distConf = flinkHome.resolve("conf");
            try (Stream<Path> files = Files.list(distConf)) {
                for (Path file : files.filter(
                                path -> !path.getFileName().toString().equals("config.yaml"))
                        .toList()) {
                    Files.copy(file, confDir.resolve(file.getFileName()));
                }
            }
            try (Stream<Path> jars = Files.list(flinkHome.resolve("lib"))) {
                for (Path jar : jars.toList()) {
                    Files.createSymbolicLink(libDir.resolve(jar.getFileName()), jar);
                }
            }
            Files.copy(connectorJar, libDir.resolve("iggy-connector-e2e.jar"));
            write(confDir.resolve("config.yaml"), configuration(distJavaOptions(distConf.resolve("config.yaml"))));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private String configuration(String javaOptions) {
        Path checkpoints = runDir.resolve("checkpoints");
        return String.join(
                "\n",
                "env.java.opts.all: " + javaOptions,
                "jobmanager.rpc.address: localhost",
                "jobmanager.bind-host: localhost",
                "jobmanager.rpc.port: " + E2eSettings.freePort(),
                "jobmanager.memory.process.size: 1024m",
                "jobmanager.execution.failover-strategy: region",
                "rest.address: localhost",
                "rest.bind-address: localhost",
                "rest.port: " + restPort,
                // The REST API caches a job's state this long, 3 s by default.
                "web.refresh-interval: 500",
                "taskmanager.bind-host: localhost",
                "taskmanager.host: localhost",
                "taskmanager.numberOfTaskSlots: " + SLOTS_PER_TASK_MANAGER,
                "taskmanager.memory.process.size: 1280m",
                // Spread the slots of a job over the TaskManagers, so a job at parallelism 2 runs on both.
                "taskmanager.load-balance.mode: SLOTS",
                "parallelism.default: 2",
                "io.tmp.dirs: " + runDir.resolve("tmp"),
                "execution.checkpointing.interval: 2s",
                "execution.checkpointing.dir: " + checkpoints.toUri(),
                "restart-strategy.type: fixed-delay",
                "restart-strategy.fixed-delay.attempts: 100",
                "restart-strategy.fixed-delay.delay: 2s",
                // A killed TaskManager is noticed within seconds, not after the default 50 s.
                "heartbeat.interval: 1000",
                "heartbeat.timeout: 5000",
                "");
    }

    /** The JVM options of the distribution's configuration, which Flink needs on Java 17. */
    private static String distJavaOptions(Path config) throws IOException {
        for (String line : Files.readAllLines(config, StandardCharsets.UTF_8)) {
            String trimmed = line.strip();
            if (trimmed.startsWith("all:") && trimmed.contains("--add-opens")) {
                return trimmed.substring("all:".length()).strip();
            }
        }
        throw new IllegalStateException("no env.java.opts.all in " + config);
    }

    private static String jobId(Pattern pattern, String output, String client) {
        Matcher matcher = pattern.matcher(output);
        if (!matcher.find()) {
            throw new IllegalStateException(client + " submitted no job:\n" + output);
        }
        return matcher.group(1);
    }

    private static void write(Path file, String content) {
        try {
            Files.createDirectories(file.getParent());
            Files.writeString(file, content, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
