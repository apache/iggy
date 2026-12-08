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
import org.apache.iggy.connector.flink.e2e.TopicReader.Row;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Runs the connector in a Flink cluster from the binary distribution, with one JobManager and two TaskManagers,
 * against two single-node Iggy clusters, {@code dc-a} and {@code dc-b}, that read each other's geo topics through
 * {@code fs} buckets. Each scenario has streams of its own, so the clusters stay up for the whole class.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Timeout(value = 10, unit = TimeUnit.MINUTES)
class FlinkConnectorE2ETest {

    private static final String DC_A = "dc-a";
    private static final String DC_B = "dc-b";
    private static final String OUTPUT_TOPIC = "rows";
    private static final int OUTPUT_PARTITIONS = 2;
    private static final Duration SHADOW_TIMEOUT = Duration.ofSeconds(90);
    private static final Duration DELIVERY_TIMEOUT = Duration.ofMinutes(3);
    private static final Duration RUNNING_TIMEOUT = Duration.ofSeconds(90);
    private static final String JOB_CLASS = "org.apache.iggy.connector.flink.e2e.job.GeoShadowsDataStreamJob";

    private final List<String> summary = new ArrayList<>();
    private E2eSettings settings;
    private ManagedProcesses processes;
    private IggyGeoCluster dcA;
    private IggyGeoCluster dcB;
    private FlinkCluster flink;
    private IggyTcpClient clientA;
    private IggyTcpClient clientB;

    @BeforeAll
    void startClusters() {
        List<String> missing = new ArrayList<>();
        Optional<E2eSettings> found = E2eSettings.fromEnvironment(missing);
        assumeTrue(
                found.isPresent(),
                () -> "the end-to-end tests are skipped: set " + missing
                        + " (see iggy-connector-flink/scripts/run-e2e.sh)");
        settings = found.get();
        System.out.println("[e2e] run directory " + settings.runDir());
        processes = new ManagedProcesses();
        try {
            Path dirA = settings.runDir().resolve(DC_A);
            Path dirB = settings.runDir().resolve(DC_B);
            Files.createDirectories(IggyGeoCluster.bucket(dirA));
            Files.createDirectories(IggyGeoCluster.bucket(dirB));
            Instant start = Instant.now();
            dcA = IggyGeoCluster.start(
                    processes, settings.serverBinary(), dirA, DC_A, DC_B, IggyGeoCluster.bucket(dirB), "0..4");
            dcB = IggyGeoCluster.start(
                    processes, settings.serverBinary(), dirB, DC_B, DC_A, IggyGeoCluster.bucket(dirA), "4..8");
            clientA = dcA.client();
            clientB = dcB.client();
            flink = FlinkCluster.start(
                    processes,
                    settings.flinkHome(),
                    settings.javaHome(),
                    settings.connectorJar(),
                    settings.runDir().resolve("flink"),
                    2);
            summary.add(String.format(
                    "setup: dc-a %s (pid %d), dc-b %s (pid %d), Flink TaskManagers %s, ready in %d ms",
                    dcA.address(),
                    dcA.pid(),
                    dcB.address(),
                    dcB.pid(),
                    flink.taskManagerPids(),
                    Duration.between(start, Instant.now()).toMillis()));
        } catch (IOException e) {
            stopClusters();
            throw new UncheckedIOException(e);
        } catch (RuntimeException | Error e) {
            stopClusters();
            throw e;
        }
    }

    @AfterAll
    void stopClusters() {
        if (clientA != null) {
            clientA.close();
        }
        if (clientB != null) {
            clientB.close();
        }
        if (processes != null) {
            processes.close();
        }
        if (!summary.isEmpty()) {
            System.out.println("[e2e] summary\n  " + String.join("\n  ", summary));
        }
    }

    @Test
    @Order(1)
    void sqlSourceAtParallelismTwoReadsTheGeoTopicAndItsShadowOnce() {
        String stream = "s1-orders";
        String group = "flink-s1";
        int perOrigin = 300;
        GeoStream geo = geoStream(stream, group);
        produceBoth(stream, 0, perOrigin);
        Duration served = awaitShadowServes(clientA, dcA.shadowStream(stream), perOrigin);
        String output = createOutput(clientA, "s1-out");

        String jobId = flink.submitSql("s1-sql-source", sourceSql("s1-sql-source", dcA, stream, group, output, 100));
        try {
            flink.awaitJobState(jobId, "RUNNING", RUNNING_TIMEOUT);
            TopicReader reader = new TopicReader(clientA, output, OUTPUT_TOPIC, OUTPUT_PARTITIONS);
            Map<String, String> expected = expectedOrigins(stream, DC_A, 0, perOrigin);
            awaitIds(reader, expected.keySet());
            Set<String> sourceTaskManagers = flink.taskManagersOf(jobId, name -> name.contains("Source"));
            Delivery delivery = settle(reader, expected);

            summary.add(String.format(
                    "s1 SQL source p=2 shadows: sent %d, received %d, duplicates %d, missing %d, wrong origin %d,"
                            + " shadow topic after %d ms, shadow served all %d ms after the sends,"
                            + " source subtasks on %s",
                    expected.size(),
                    delivery.received(),
                    delivery.duplicates(),
                    delivery.missing().size(),
                    delivery.wrongOrigin().size(),
                    geo.shadowTopicAfter().toMillis(),
                    served.toMillis(),
                    sourceTaskManagers));
            assertThat(delivery.missing()).isEmpty();
            assertThat(delivery.unexpected()).isEmpty();
            assertThat(delivery.wrongOrigin()).isEmpty();
            assertThat(delivery.duplicates()).isZero();
            assertThat(sourceTaskManagers).hasSize(2);
        } finally {
            cancelQuietly(jobId);
        }
    }

    @Test
    @Order(2)
    void sqlSourceLosesNoMessageWhenATaskManagerIsKilled()
            throws InterruptedException, ExecutionException, TimeoutException {
        String stream = "s2-orders";
        String group = "flink-s2";
        int perOrigin = 1500;
        geoStream(stream, group);
        String output = createOutput(clientA, "s2-out");
        Map<String, String> expected = expectedOrigins(stream, DC_A, 0, perOrigin);

        String jobId = flink.submitSql("s2-sql-recovery", sourceSql("s2-sql-recovery", dcA, stream, group, output, 50));
        CompletableFuture<Void> producer = CompletableFuture.runAsync(() -> produceSlowly(stream, perOrigin));
        try {
            flink.awaitJobState(jobId, "RUNNING", RUNNING_TIMEOUT);
            TopicReader reader = new TopicReader(clientA, output, OUTPUT_TOPIC, OUTPUT_PARTITIONS);
            Waits.until(
                    "rows of both origins and two completed checkpoints",
                    DELIVERY_TIMEOUT,
                    () -> {
                        List<Row> rows = reader.read();
                        return rows.stream().anyMatch(row -> DC_B.equals(row.dc()))
                                && rows.size() >= 300
                                && flink.completedCheckpoints(jobId) >= 2;
                    },
                    () -> reader.read().size() + " rows, " + flink.completedCheckpoints(jobId) + " checkpoints");
            Set<String> sourceTaskManagers = flink.taskManagersOf(jobId, name -> name.contains("Source"));
            String victim = sourceTaskManagers.iterator().next();
            int rowsAtKill = reader.read().size();
            long checkpointsAtKill = flink.completedCheckpoints(jobId);
            long pid = flink.killTaskManager(victim);
            Instant killedAt = Instant.now();
            String replacement = flink.startTaskManager();
            Waits.until(
                    "the job to restore a checkpoint and run again",
                    RUNNING_TIMEOUT,
                    () -> flink.restoredCheckpoint(jobId) >= 0 && "RUNNING".equals(flink.jobState(jobId)),
                    () -> "state " + flink.jobState(jobId) + ", restored " + flink.restoredCheckpoint(jobId));
            Duration recovery = Duration.between(killedAt, Instant.now());
            long restored = flink.restoredCheckpoint(jobId);

            producer.get(5, TimeUnit.MINUTES);
            awaitIds(reader, expected.keySet());
            Delivery delivery = settle(reader, expected);
            List<String> failures = flink.exceptions(jobId);

            summary.add(String.format(
                    "s2 SQL source recovery: killed %s (pid %d) after %d rows and %d checkpoints, started %s,"
                            + " restored checkpoint %d within %d ms; sent %d, received %d, duplicates %d, missing %d,"
                            + " wrong origin %d; failures %s",
                    victim,
                    pid,
                    rowsAtKill,
                    checkpointsAtKill,
                    replacement,
                    restored,
                    recovery.toMillis(),
                    expected.size(),
                    delivery.received(),
                    delivery.duplicates(),
                    delivery.missing().size(),
                    delivery.wrongOrigin().size(),
                    failures));
            assertThat(failures).isNotEmpty();
            assertThat(delivery.missing()).isEmpty();
            assertThat(delivery.unexpected()).isEmpty();
            assertThat(delivery.wrongOrigin()).isEmpty();
        } finally {
            producer.cancel(true);
            cancelQuietly(jobId);
            flink.awaitTaskManagers(2);
        }
    }

    @Test
    @Order(3)
    void sqlSinkAtParallelismTwoWritesEveryRowOnce() {
        int rows = 2000;
        String output = createOutput(clientA, "s3-out");
        String sql = String.join(
                "\n",
                "SET 'pipeline.name' = 's3-sql-sink';",
                "CREATE TABLE generated (seq BIGINT) WITH (",
                "  'connector' = 'datagen',",
                "  'fields.seq.kind' = 'sequence',",
                "  'fields.seq.start' = '0',",
                "  'fields.seq.end' = '" + (rows - 1) + "'",
                ");",
                "CREATE TABLE out_rows (id STRING, dc STRING, seq BIGINT) WITH (",
                "  " + connection(dcA) + ",",
                "  'stream' = '" + output + "',",
                "  'topic' = '" + OUTPUT_TOPIC + "',",
                "  'format' = 'json',",
                "  'sink.parallelism' = '2',",
                "  'sink.batch-size' = '50'",
                ");",
                "INSERT INTO out_rows SELECT CONCAT('s3/generated/', CAST(seq AS STRING)), 'generated', seq"
                        + " FROM generated;",
                "");

        Instant start = Instant.now();
        String jobId = flink.submitSql("s3-sql-sink", sql);
        try {
            flink.awaitJobState(jobId, "FINISHED", DELIVERY_TIMEOUT);
            Duration finished = Duration.between(start, Instant.now());
            List<String> vertices = flink.vertexNames(jobId);
            Set<String> sinkTaskManagers = flink.taskManagersOf(jobId, name -> name.contains("out_rows"));
            TopicReader reader = new TopicReader(clientA, output, OUTPUT_TOPIC, OUTPUT_PARTITIONS);
            List<Row> read = reader.read();
            Map<String, Long> counts =
                    read.stream().collect(Collectors.groupingBy(Row::id, TreeMap::new, Collectors.counting()));
            Set<String> expected = new HashSet<>();
            for (int seq = 0; seq < rows; seq++) {
                expected.add("s3/generated/" + seq);
            }
            Set<String> missing = new HashSet<>(expected);
            missing.removeAll(counts.keySet());
            long duplicates = read.size() - counts.size();
            Map<Integer, Long> perPartition =
                    read.stream().collect(Collectors.groupingBy(Row::partition, TreeMap::new, Collectors.counting()));

            summary.add(String.format(
                    "s3 SQL sink p=2: generated %d, read back %d, duplicates %d, missing %d, per output partition %s,"
                            + " sink subtasks on %s, vertices %s, job finished in %d ms",
                    rows,
                    read.size(),
                    duplicates,
                    missing.size(),
                    perPartition,
                    sinkTaskManagers,
                    vertices,
                    finished.toMillis()));
            assertThat(missing).isEmpty();
            assertThat(counts.keySet()).isEqualTo(expected);
            assertThat(duplicates).isZero();
            assertThat(sinkTaskManagers).hasSize(2);
        } finally {
            cancelQuietly(jobId);
        }
    }

    @Test
    @Order(4)
    void dataStreamSourceWithShadowsAtParallelismTwoReadsEveryMessageOnce() {
        String stream = "s4-orders";
        String group = "flink-s4";
        int perOrigin = 300;
        geoStream(stream, group);
        produceBoth(stream, 0, perOrigin);
        Duration served = awaitShadowServes(clientA, dcA.shadowStream(stream), perOrigin);
        String output = createOutput(clientA, "s4-out");

        String jobId = flink.submitJar(
                settings.jobJar(),
                JOB_CLASS,
                List.of(dcA.address(), stream, GeoTopics.TOPIC, group, output, OUTPUT_TOPIC));
        try {
            flink.awaitJobState(jobId, "RUNNING", RUNNING_TIMEOUT);
            TopicReader reader = new TopicReader(clientA, output, OUTPUT_TOPIC, OUTPUT_PARTITIONS);
            Map<String, String> expected = expectedOrigins(stream, DC_A, 0, perOrigin);
            awaitIds(reader, expected.keySet());
            Set<String> sourceTaskManagers = flink.taskManagersOf(jobId, name -> name.contains("Source"));
            Delivery delivery = settle(reader, expected);

            summary.add(String.format(
                    "s4 DataStream source p=2 withShadows: sent %d, received %d, duplicates %d, missing %d,"
                            + " wrong origin %d, shadow served all %d ms after the sends, source subtasks on %s",
                    expected.size(),
                    delivery.received(),
                    delivery.duplicates(),
                    delivery.missing().size(),
                    delivery.wrongOrigin().size(),
                    served.toMillis(),
                    sourceTaskManagers));
            assertThat(delivery.missing()).isEmpty();
            assertThat(delivery.unexpected()).isEmpty();
            assertThat(delivery.wrongOrigin()).isEmpty();
            assertThat(delivery.duplicates()).isZero();
            assertThat(sourceTaskManagers).hasSize(2);
        } finally {
            cancelQuietly(jobId);
        }
    }

    @Test
    @Order(5)
    void sqlJobMovedToTheOtherDatacenterResumesFromTheCarriedPositions() {
        String stream = "s5-orders";
        String group = "flink-s5";
        int firstHalf = 200;
        int total = 400;
        geoStream(stream, group);
        GeoTopics.createGroup(clientB, stream, group);
        GeoTopics.awaitShadowTopic(clientB, dcB.shadowStream(stream), SHADOW_TIMEOUT);
        GeoTopics.createGroup(clientB, dcB.shadowStream(stream), group);
        produceBoth(stream, 0, firstHalf);
        awaitShadowServes(clientA, dcA.shadowStream(stream), firstHalf);
        String outputA = createOutput(clientA, "s5-out");
        String outputB = createOutput(clientB, "s5-out");

        assertThat(storedOffsets(clientB, stream, dcB.shadowStream(stream), group, DC_B))
                .as("dc-b holds no position before dc-a reads")
                .isEmpty();

        // dc-a reads the first half and stores its positions at a completed checkpoint.
        String jobA = flink.submitSql("s5-sql-dc-a", sourceSql("s5-sql-dc-a", dcA, stream, group, outputA, 100));
        TopicReader readerA = new TopicReader(clientA, outputA, OUTPUT_TOPIC, OUTPUT_PARTITIONS);
        Map<Log, Long> storedInA;
        try {
            flink.awaitJobState(jobA, "RUNNING", RUNNING_TIMEOUT);
            awaitIds(readerA, expectedOrigins(stream, DC_A, 0, firstHalf).keySet());
            Map<Log, Long> lastReadInA = lastOffsets(readerA.read(), DC_A);
            Waits.until(
                    "dc-a to store the positions of every row it read",
                    DELIVERY_TIMEOUT,
                    () -> storedOffsets(clientA, stream, dcA.shadowStream(stream), group, DC_A)
                            .equals(lastReadInA),
                    () -> "stored " + storedOffsets(clientA, stream, dcA.shadowStream(stream), group, DC_A) + ", read "
                            + lastReadInA);
            storedInA = lastReadInA;
        } finally {
            cancelQuietly(jobA);
        }
        List<Row> rowsA = readerA.read();

        // The second half arrives while no job runs, and dc-b takes the positions that dc-a stored.
        produceBoth(stream, firstHalf, total);
        Instant carryStart = Instant.now();
        Waits.until(
                "dc-b to take the positions of dc-a",
                Duration.ofSeconds(60),
                () -> storedOffsets(clientB, stream, dcB.shadowStream(stream), group, DC_B)
                        .equals(storedInA),
                () -> "dc-b holds " + storedOffsets(clientB, stream, dcB.shadowStream(stream), group, DC_B)
                        + ", dc-a stored " + storedInA);
        Duration carried = Duration.between(carryStart, Instant.now());

        String jobB = flink.submitSql("s5-sql-dc-b", sourceSql("s5-sql-dc-b", dcB, stream, group, outputB, 100));
        try {
            flink.awaitJobState(jobB, "RUNNING", RUNNING_TIMEOUT);
            TopicReader readerB = new TopicReader(clientB, outputB, OUTPUT_TOPIC, OUTPUT_PARTITIONS);
            Map<String, String> expectedInB = expectedOrigins(stream, DC_B, 0, total);
            Set<String> readInA = rowsA.stream().map(Row::id).collect(Collectors.toSet());
            Set<String> leftForB = new HashSet<>(expectedInB.keySet());
            leftForB.removeAll(readInA);
            awaitIds(readerB, leftForB);
            Waits.pause(Duration.ofSeconds(3));
            List<Row> rowsB = readerB.read();

            Set<String> union = new HashSet<>(readInA);
            rowsB.forEach(row -> union.add(row.id()));
            Set<String> missing = new HashSet<>(expectedInB.keySet());
            missing.removeAll(union);
            long rereadInB =
                    rowsB.stream().filter(row -> readInA.contains(row.id())).count();
            long duplicatesInB =
                    rowsB.size() - rowsB.stream().map(Row::id).distinct().count();
            List<String> wrongOrigin = wrongOrigins(rowsB, expectedInB);
            Map<Log, Long> firstReadInB = firstOffsets(rowsB, DC_B);
            Map<Log, Long> resumedAt = new TreeMap<>();
            storedInA.forEach((log, offset) -> resumedAt.put(log, offset + 1));

            summary.add(String.format(
                    "s5 move dc-a -> dc-b: %d sent, dc-a read %d, positions %s, held by dc-b %d ms after the second half was sent, dc-b read"
                            + " %d starting at %s, read again in dc-b %d, duplicates in dc-b %d, missing %d,"
                            + " wrong origin %d",
                    2 * total,
                    rowsA.size(),
                    storedInA,
                    carried.toMillis(),
                    rowsB.size(),
                    firstReadInB,
                    rereadInB,
                    duplicatesInB,
                    missing.size(),
                    wrongOrigin.size()));
            assertThat(missing).isEmpty();
            assertThat(wrongOrigin).isEmpty();
            assertThat(firstReadInB).isEqualTo(resumedAt);
        } finally {
            cancelQuietly(jobB);
        }
    }

    /** Creates the stream and its geo topic in both clusters and the group in dc-a, on the topic and its shadow. */
    private GeoStream geoStream(String stream, String group) {
        for (IggyTcpClient client : List.of(clientA, clientB)) {
            GeoTopics.createStream(client, stream);
            GeoTopics.createGeoTopic(client, stream);
        }
        Duration shadowTopicAfter = GeoTopics.awaitShadowTopic(clientA, dcA.shadowStream(stream), SHADOW_TIMEOUT);
        GeoTopics.createGroup(clientA, stream, group);
        GeoTopics.createGroup(clientA, dcA.shadowStream(stream), group);
        return new GeoStream(shadowTopicAfter);
    }

    private void produceBoth(String stream, int from, int to) {
        GeoTopics.produce(clientA, stream, DC_A, from, to);
        GeoTopics.produce(clientB, stream, DC_B, from, to);
    }

    /** Sends to both clusters in small batches for some seconds, so a job reads while they arrive. */
    private void produceSlowly(String stream, int perOrigin) {
        try (IggyTcpClient producerA = dcA.client();
                IggyTcpClient producerB = dcB.client()) {
            int step = 10;
            for (int from = 0; from < perOrigin; from += step) {
                int to = Math.min(perOrigin, from + step);
                GeoTopics.produce(producerA, stream, DC_A, from, to);
                GeoTopics.produce(producerB, stream, DC_B, from, to);
                Waits.pause(Duration.ofMillis(20));
            }
        }
    }

    /** Waits until the shadow topic in this cluster serves {@code count} messages, and returns how long it took. */
    private Duration awaitShadowServes(IggyTcpClient client, String shadowStream, int count) {
        Instant start = Instant.now();
        TopicReader reader = new TopicReader(client, shadowStream, GeoTopics.TOPIC, GeoTopics.PARTITIONS);
        Waits.until(
                count + " messages in " + shadowStream,
                SHADOW_TIMEOUT,
                () -> reader.read().size() >= count,
                () -> reader.read().size() + " served");
        return Duration.between(start, Instant.now());
    }

    private static String createOutput(IggyTcpClient client, String stream) {
        GeoTopics.createStream(client, stream);
        GeoTopics.createTopic(client, stream, OUTPUT_TOPIC, OUTPUT_PARTITIONS);
        return stream;
    }

    private static String connection(IggyGeoCluster cluster) {
        return String.format(
                "'connector' = 'iggy', 'address' = '%s', 'username' = '%s', 'password' = '%s'",
                cluster.address(), IggyGeoCluster.USERNAME, IggyGeoCluster.PASSWORD);
    }

    /** A job that copies the geo topic and its shadows of {@code cluster} to {@code output} with the origin. */
    private static String sourceSql(
            String pipeline, IggyGeoCluster cluster, String stream, String group, String output, int pollBatch) {
        return String.join(
                "\n",
                "SET 'pipeline.name' = '" + pipeline + "';",
                "CREATE TABLE source_rows (",
                "  id STRING,",
                "  dc STRING,",
                "  seq BIGINT,",
                "  origin STRING METADATA VIRTUAL,",
                "  `partition` INT METADATA VIRTUAL,",
                "  `offset` BIGINT METADATA VIRTUAL",
                ") WITH (",
                "  " + connection(cluster) + ",",
                "  'stream' = '" + stream + "',",
                "  'topic' = '" + GeoTopics.TOPIC + "',",
                "  'consumer-group' = '" + group + "',",
                "  'format' = 'json',",
                "  'shadows' = 'true',",
                "  'shadows.discovery-interval' = '1 s',",
                "  'scan.poll.batch-size' = '" + pollBatch + "'",
                ");",
                "CREATE TABLE out_rows (",
                "  id STRING,",
                "  dc STRING,",
                "  seq BIGINT,",
                "  origin STRING,",
                "  src_partition INT,",
                "  src_offset BIGINT",
                ") WITH (",
                "  " + connection(cluster) + ",",
                "  'stream' = '" + output + "',",
                "  'topic' = '" + OUTPUT_TOPIC + "',",
                "  'format' = 'json',",
                "  'sink.batch-size' = '10',",
                "  'sink.flush-interval' = '200 ms'",
                ");",
                "INSERT INTO out_rows SELECT id, dc, seq, origin, `partition`, `offset` FROM source_rows;",
                "");
    }

    /**
     * The id of each message that both origins sent, from {@code from} to {@code to}, with the origin that a reader in
     * {@code local} sees: none for its own messages, the writer's for a shadow's.
     */
    private static Map<String, String> expectedOrigins(String stream, String local, int from, int to) {
        Map<String, String> expected = new HashMap<>();
        for (String origin : List.of(DC_A, DC_B)) {
            for (int seq = from; seq < to; seq++) {
                expected.put(GeoTopics.messageId(stream, origin, seq), origin.equals(local) ? null : origin);
            }
        }
        return expected;
    }

    private static void awaitIds(TopicReader reader, Set<String> ids) {
        Waits.until(
                ids.size() + " distinct rows",
                DELIVERY_TIMEOUT,
                () -> reader.read().stream()
                        .map(Row::id)
                        .collect(Collectors.toSet())
                        .containsAll(ids),
                () -> {
                    Set<String> missing = new HashSet<>(ids);
                    reader.read().forEach(row -> missing.remove(row.id()));
                    return missing.size() + " missing, such as "
                            + missing.stream().sorted().limit(5).toList();
                });
    }

    /** Reads again after a few checkpoint intervals, so late duplicates show, and checks the rows. */
    private static Delivery settle(TopicReader reader, Map<String, String> expected) {
        Waits.pause(Duration.ofSeconds(5));
        List<Row> rows = reader.read();
        Map<String, Long> counts = rows.stream().collect(Collectors.groupingBy(Row::id, Collectors.counting()));
        Set<String> missing = new HashSet<>(expected.keySet());
        missing.removeAll(counts.keySet());
        Set<String> unexpected = new HashSet<>(counts.keySet());
        unexpected.removeAll(expected.keySet());
        return new Delivery(
                rows.size(), missing, unexpected, rows.size() - counts.size(), wrongOrigins(rows, expected));
    }

    private static List<String> wrongOrigins(List<Row> rows, Map<String, String> expected) {
        return rows.stream()
                .filter(row -> expected.containsKey(row.id()) && !Objects.equals(expected.get(row.id()), row.origin()))
                .map(Row::json)
                .toList();
    }

    /** The highest source offset that the rows hold per log, a log being an origin and partition. */
    private static Map<Log, Long> lastOffsets(List<Row> rows, String local) {
        Map<Log, Long> offsets = new TreeMap<>();
        rows.forEach(row -> offsets.merge(Log.of(row, local), row.sourceOffset(), Math::max));
        return offsets;
    }

    private static Map<Log, Long> firstOffsets(List<Row> rows, String local) {
        Map<Log, Long> offsets = new TreeMap<>();
        rows.forEach(row -> offsets.merge(Log.of(row, local), row.sourceOffset(), Math::min));
        return offsets;
    }

    /**
     * The external offsets that {@code group} holds in the cluster of {@code client}, per log: the topic holds the
     * messages of {@code local}, the shadow topic those of the other origin.
     */
    private static Map<Log, Long> storedOffsets(
            IggyTcpClient client, String stream, String shadowStream, String group, String local) {
        String other = DC_A.equals(local) ? DC_B : DC_A;
        Map<Log, Long> offsets = new TreeMap<>();
        for (long partition = 0; partition < GeoTopics.PARTITIONS; partition++) {
            int index = (int) partition;
            GeoTopics.externalOffset(client, stream, group, partition)
                    .map(BigInteger::longValueExact)
                    .ifPresent(offset -> offsets.put(new Log(local, index), offset));
            GeoTopics.externalOffset(client, shadowStream, group, partition)
                    .map(BigInteger::longValueExact)
                    .ifPresent(offset -> offsets.put(new Log(other, index), offset));
        }
        return offsets;
    }

    private void cancelQuietly(String jobId) {
        try {
            String state = flink.jobState(jobId);
            if (!Set.of("FINISHED", "CANCELED", "FAILED").contains(state)) {
                flink.cancel(jobId);
            }
        } catch (RuntimeException | AssertionError e) {
            System.out.println("[e2e] cannot cancel job " + jobId + ": " + e.getMessage());
        }
    }

    private record GeoStream(Duration shadowTopicAfter) {}

    private record Delivery(
            int received, Set<String> missing, Set<String> unexpected, long duplicates, List<String> wrongOrigin) {}

    /** The log of one origin's partition, named the same in both datacenters. */
    private record Log(String origin, int partition) implements Comparable<Log> {

        static Log of(Row row, String local) {
            return new Log(row.origin() == null ? local : row.origin(), row.sourcePartition());
        }

        @Override
        public int compareTo(Log other) {
            int byOrigin = origin.compareTo(other.origin);
            return byOrigin != 0 ? byOrigin : Integer.compare(partition, other.partition);
        }

        @Override
        public String toString() {
            return origin + "/" + partition;
        }
    }
}
