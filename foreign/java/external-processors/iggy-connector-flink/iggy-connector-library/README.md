# Apache Iggy Connector Library

Core connector library for integrating Apache Iggy with stream processing engines.

## Overview

This library provides framework-agnostic abstractions and Flink-specific implementations for reading from and writing to Iggy streams.

### Package Structure

```text
org.apache.iggy.connector/
├── config/              - Configuration classes (connection, offset, retry)
├── serialization/       - Serialization/deserialization interfaces
├── offset/              - Offset tracking abstractions
├── partition/           - Partition discovery and assignment
├── error/               - Exception hierarchy
├── util/                - Utility classes (client pooling, metrics)
└── flink/               - Flink-specific implementations
    ├── source/          - Flink Source API integration
    ├── sink/            - Flink Sink API integration
    ├── table/           - Flink SQL and Table API connector
    └── config/          - Flink-specific configuration
```

## Design Philosophy

### Framework-Agnostic Core

The `org.apache.iggy.connector.*` packages (excluding `flink`) are designed to be framework-agnostic and reusable across different stream processing engines (Spark, Beam, etc.).

**Design Principles:**

- No Flink imports in common packages
- Interface-based for extensibility
- Serializable for distributed execution
- Well-documented for external use

### Flink Integration

The `org.apache.iggy.connector.flink.*` packages provide Flink-specific implementations:

- Implement Flink's Source and Sink APIs
- Wrap common abstractions with Flink-specific adapters
- Handle Flink checkpointing and state management

## Usage

### As a Dependency

```kotlin
dependencies {
    implementation("org.apache.iggy:flink-connector:<version>")
    compileOnly("org.apache.flink:flink-streaming-java:2.3.0")
}
```

### TCP Connection

The Flink source and sink use Iggy's native TCP transport. Configure both with
the same `IggyConnectionConfig`:

```java
IggyConnectionConfig connectionConfig = IggyConnectionConfig.builder()
        .serverAddress("localhost:8090")
        .username("iggy")
        .password("iggy")
        .connectionTimeout(Duration.ofSeconds(30))
        .requestTimeout(Duration.ofSeconds(30))
        .maxRetries(3)
        .retryBackoff(Duration.ofMillis(100))
        .enableTls(false)
        .build();
```

The server address accepts the following formats:

- `host`, using the default TCP port `8090`
- `host:port`
- `tcp://host:port`
- bracketed IPv6, such as `tcp://[::1]:8090`

Only TCP endpoints are accepted. HTTP URLs and addresses containing user info,
paths, queries, or fragments are rejected during client creation. When TLS is
enabled, the connector still uses the configured TCP endpoint.

The sink uses the blocking TCP client because Flink's `SinkWriter` flush API is
synchronous. Closing the writer flushes pending messages before closing the TCP
connection.

### Sink partitioning

With partition ID or message key partitioning, the sink reads each record's key
when it buffers the record. A flush sends one batch per key and keeps record
order within each key. Records without a key use balanced partitioning.
The batch size limits the total buffered records across all keys.

### Source offsets and checkpoints

Flink assigns the partitions to the source readers, so the source runs at any
parallelism. The readers do not join the Iggy consumer group: the server
accepts a group's polls and offset stores only on the partitions that it
assigned to the member, which differ from Flink's assignment. Each reader polls
as a plain consumer from an offset that it tracks itself, never commits on
poll, and keeps the positions in the external offsets of the consumer group
named by `setConsumerGroup`, as the Kafka gateway does for a Kafka group.
External offsets need no membership and hold no messages back from retention.

Each checkpoint holds, for each partition, the offset after the last message
that the source emitted. When a checkpoint completes, the source stores that
position as the consumer group's external offset.

- Create the consumer group on the topic before the job starts. The server
  stores an external offset only for a group that exists, so the source reads a
  topic once its group exists, and logs a warning while it waits. Deleting the
  group deletes its external offsets.

- A job restored from a checkpoint reads each partition from the checkpoint's
  position. The messages emitted after that checkpoint are read again, so the
  source delivers at least once.
- The consumer group's offset never runs ahead of a completed checkpoint. It
  lags the messages the job has read by up to one checkpoint interval. Without
  checkpointing enabled, the source stores no offsets.
- Each partition has at most one store in flight. A checkpoint that completes
  while it runs replaces the offset that waits behind it, and the partitions
  store in parallel. A reader that closes waits up to 10 seconds for its
  stores.
- A job that starts without a checkpoint reads each partition after the
  consumer group's external offset. Without one it reads after the offset that
  the group stored as itself, which is where an older version of the connector
  kept its positions. Without either, the reset strategy of `setOffsetConfig`
  decides: `EARLIEST`, the default, reads from the first message that retention
  kept, `LATEST` from the end of the partition when it is first read, and
  `NONE` fails the job. Only the reset strategy of `OffsetConfig` applies, and
  an `OffsetConfig` built without one has `LATEST`.
- External offsets hold no messages back from retention. When retention removed
  messages that a partition had not read yet, the source logs a warning with
  the lost offsets and reads on from the first message that is left.
- Checkpoints written by an older version of the connector are read, and each
  partition resumes from the checkpoint, or from the group's offsets as above.
- A job of an older version upgrades in place: from its first completed
  checkpoint the source stores external offsets. The offsets that the group
  stored as itself would hold retention back for good, so once the external
  offset of a partition exists, the split enumerator joins the group, deletes
  the group's own offset of that partition, and leaves the group when none is
  left. Stop the old job before the new one starts, as for any upgrade from a
  savepoint.
- A restored reader hands the splits of its checkpoint back to the split
  enumerator, which assigns each to the reader that owns it, unless the split
  was retired or assigned again since. So after a rescale and a later failover,
  no partition is read by two readers.

### Records, timestamps and watermarks

Each record's `RecordMetadata` holds its stream, topic, partition and offset,
the time Iggy appended the message, in microseconds, and its user headers as
the SDK's `HeaderKey` and `HeaderValue`, which keep the kind of each key and
value, and the source gives each record the time Iggy appended it, in milliseconds,
as its Flink timestamp. Each partition emits through its own split output, so
Flink keeps a watermark per partition and takes the lowest. A partition that
receives no messages holds that watermark back unless the watermark strategy
declares idleness:

```java
WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))
        .withIdleness(Duration.ofSeconds(30))
```

### Geo topics and shadow topics

A geo topic exists in each datacenter under the same stream and topic name. In
this cluster, the messages written in another datacenter are in a read-only
shadow topic of the same name, in the shadow stream of that datacenter, for
example `__shadow_dc-b_orders/payments`. `withShadows()` reads the topic and
each of its shadow topics as one source:

```java
IggySource<Event> source = IggySource.<Event>builder()
        .setConnectionConfig(connectionConfig)
        .setStreamId("orders")
        .setTopicId("payments")
        .setConsumerGroup("billing")
        .setDeserializer(new JsonDeserializationSchema<>(Event.class))
        .withShadows()
        .setGeoSources(GeoSources.BOTH)
        .setDiscoveryInterval(Duration.ofSeconds(5))
        .build();
```

- The source finds the shadow topics by `shadow_origin` and by name, as the
  Java SDK's `IggyGeoConsumer` does, and lists the streams again every
  discovery interval, 5 seconds by default. It reads a new shadow topic or new
  partitions without a restart.
- `setGeoSources` chooses the topics: `GeoSources.BOTH`, the default,
  `GeoSources.LOCAL_ONLY` or `GeoSources.SHADOWS_ONLY`. It and
  `setDiscoveryInterval` are refused without `withShadows()`.
- When it reads the topic in this cluster, the source refuses to start for a
  topic that is not a geo topic or a stream that is a shadow stream.
- Create the consumer group on the topic and on each shadow topic, with the
  same name. The source reads each topic once the group exists there, and logs
  a warning for each topic that waits for its group or cannot be looked up.
- `RecordMetadata.getOrigin()` names the datacenter that wrote a record of a
  shadow topic, the `shadow_origin` of its stream. It is empty for a record of
  the topic in this cluster.
- Order holds within one origin and partition only. Records of a shadow topic
  arrive seconds after those of the topic in their own datacenter, and a quiet
  shadow topic holds back event time unless the watermark strategy declares
  idleness, see above.
- When a shadow topic is gone, such as the shadow of a retired origin, the
  source stops reading its partitions: it drops their buffered records, takes
  them out of later checkpoints and stores no more offsets for them. A reader
  that polls a shadow topic whose stream or topic is missing waits and
  polls it again after the discovery interval instead of failing the job. Any
  other error of a shadow topic, and any error of the topic in this cluster,
  fails the job as before.

Each partition of each topic is its own split, named by its stream, topic and
partition, and the source stores the external offsets of its consumer group on
each topic when a checkpoint completes, as above. Iggy carries external offsets
between the datacenters on the geo topic and on its shadow topics, so a job
that moves to another datacenter starts there without a checkpoint and resumes
each topic from the group's offset.

External offsets have no members in Iggy, so a position stored in another
datacenter moves them at any time, also while a job reads here. Run one job per
consumer group in one datacenter at a time: two jobs that read one geo topic
under one group in two datacenters at once undo each other's positions.

To move a job to another datacenter:

1. Stop the job, or let it fail with its datacenter, after its last completed
   checkpoint.
2. Create the consumer groups in the other datacenter with the same names,
   on the geo topic and on each shadow topic.
3. Start the job there, best without a checkpoint or savepoint of the old
   datacenter. Each topic resumes from the external offset its group stored at
   the last completed checkpoint, so the job reads again at most what it
   emitted after that checkpoint.

`orders/payments` exists in both datacenters but holds a different log in
each, so the offsets of a checkpoint do not apply to the other one. Each split
of a checkpoint names the cluster it was read from, by the name that the server
reports in its cluster metadata, the `[cluster]` name of its configuration. A
split restored in a cluster of another name starts from the group's external
offset, as above. Give the cluster of each datacenter its own name: a server
without clustering enabled reports `single-node`, so the source cannot tell two
such datacenters apart, and a checkpoint of one restored in the other reads at
offsets of the wrong log.

### Flink SQL and the Table API

The library registers the `iggy` table connector. A table reads a topic, or a
geo topic with its shadow topics, as an unbounded, insert-only source, and
writes insert-only rows to a topic of this cluster. Any Flink format that
encodes or decodes rows serves as the `format`, such as `json`, `csv`, `raw`
or `avro`, when its jar is on the classpath. The job needs the Flink table
modules, which a Flink distribution ships in `lib/`.

For `sql-client.sh` and other SQL jobs that bring no jar of their own, put
`org.apache.iggy:flink-sql-connector` into the `lib/` directory of the Flink
distribution, as `flink-sql-connector-kafka` for Kafka. It bundles the
connector with the Iggy SDK and its dependencies, relocated under
`org.apache.iggy.connector.flink.shaded`, and leaves out Flink and the
logging, which the distribution provides. Its `META-INF/LICENSE` and
`META-INF/NOTICE` cover the bundled dependencies. Build it from source with
`./gradlew :iggy-connector-library:shadowJar`, into
`build/libs/flink-sql-connector-<version>.jar`. A job that builds its own jar
depends on `org.apache.iggy:flink-connector` instead.

```sql
CREATE TABLE payments (
  id BIGINT,
  amount DECIMAL(10, 2),
  event_time TIMESTAMP(3),
  origin STRING METADATA VIRTUAL,
  `partition` INT METADATA VIRTUAL,
  `offset` BIGINT METADATA VIRTUAL,
  append_time TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'iggy',
  'address' = 'localhost:8090',
  'username' = 'iggy',
  'password' = 'iggy',
  'stream' = 'orders',
  'topic' = 'payments',
  'consumer-group' = 'billing',
  'format' = 'json'
);

CREATE TABLE large_payments (
  id BIGINT,
  amount DECIMAL(10, 2)
) WITH (
  'connector' = 'iggy',
  'address' = 'localhost:8090',
  'username' = 'iggy',
  'password' = 'iggy',
  'stream' = 'billing',
  'topic' = 'large-payments',
  'format' = 'json'
);

INSERT INTO large_payments SELECT id, amount FROM payments WHERE amount > 1000;
```

#### Options

| Option | Required | Default | Meaning |
| --- | --- | --- | --- |
| `connector` | yes | | `iggy` |
| `address` | yes | | The TCP address of the server: `host`, `host:port` or `tcp://host:port`. |
| `username` | yes | | The Iggy user. |
| `password` | yes | | The password of the user. |
| `stream` | yes | | The stream, by name or numeric id. |
| `topic` | yes | | The topic, by name or numeric id. |
| `format` | yes | | The format of the messages, with its own options, such as `json.ignore-parse-errors`. |
| `tls` | no | `false` | Connect with TLS. |
| `connection.timeout` | no | `30 s` | How long to wait for the connection. |
| `request.timeout` | no | `30 s` | How long to wait for the answer to a request. |
| `retries` | no | `3` | How many times the client tries to reconnect after it loses the connection to the server. |
| `retry.backoff` | no | `100 ms` | How long the client waits between two attempts to reconnect. |
| `consumer-group` | to read | | The consumer group whose external offsets the source stores. It must exist on the topic. |
| `scan.poll.batch-size` | no | `100` | How many messages the source polls from a partition at once, at most 4294967295. |
| `shadows` | no | `false` | Read the geo topic with its shadow topics. |
| `shadows.sources` | no | `both` | With `shadows`: `both`, `local-only` or `shadows-only`. |
| `shadows.discovery-interval` | no | `5 s` | With `shadows`: how often the source looks for shadow topics that appeared or went away. |
| `scan.watermark.idle-timeout` | no | | Flink's option: how long a partition may stay quiet before it stops holding back the watermark. |
| `sink.batch-size` | no | `100` | How many rows the sink buffers before it sends them. |
| `sink.flush-interval` | no | `5 s` | How old the buffer may get before the next row sends it. |
| `sink.partitioner` | no | `balanced` | `balanced`, where the server spreads the messages, or `partition-id`. |
| `sink.partition-id` | with `partition-id` | | The partition, from 0, that every message goes to. |
| `sink.parallelism` | no | | The parallelism of the sink. |

`shadows.sources` and `shadows.discovery-interval` are refused without
`'shadows' = 'true'`, and `sink.partition-id` without
`'sink.partitioner' = 'partition-id'`. A format that encodes a changelog, such
as `debezium-json`, is refused.

The source has no startup mode option. A job that starts without a checkpoint
reads each partition after the consumer group's external offset, or after the
offset the group stored as itself when it has none, or from the first message
that retention kept when it has neither, as the DataStream source does with its
default `EARLIEST` reset strategy. To start elsewhere, store the group's
external offsets before the job starts.

#### Metadata columns

| Key | Type | Meaning |
| --- | --- | --- |
| `origin` | `STRING NULL` | The origin that wrote the message, the `shadow_origin` of its shadow stream. NULL for the topic of this cluster. |
| `stream` | `STRING NOT NULL` | The stream the message was read from: `stream` for the topic of this cluster, the shadow stream for a shadow topic. |
| `topic` | `STRING NOT NULL` | The topic the message was read from. |
| `partition` | `INT NOT NULL` | The partition of the message. |
| `offset` | `BIGINT NOT NULL` | The offset of the message in its partition. |
| `timestamp` | `TIMESTAMP_LTZ(3) NOT NULL` | The time the message was appended to the log. |
| `headers` | `MAP<STRING, BYTES> NOT NULL` | The user headers, by the key encoding below. A value holds the bytes Iggy stores for it: the UTF-8 bytes of a string, the little-endian bytes of a number. |

The metadata columns are read only. Declare them `VIRTUAL` in a table that
the job also writes to, and the sink ignores them.

An Iggy header key has a kind, so a string key `A` and a uint8 key `65` are
two headers. The `headers` column keeps them apart with the key's kind:

- A string key is its text: `headers['trace-id']`.
- A key of another kind is the lowercase kind, a colon and the key's bytes in
  lowercase hex: the uint8 key `65` is `headers['uint8:41']`, the raw key
  `0x0a0b` is `headers['raw:0a0b']`. The kinds are `raw`, `bool`, `int8`,
  `int16`, `int32`, `int64`, `int128`, `uint8`, `uint16`, `uint32`, `uint64`,
  `uint128`, `float32` and `float64`.

A message whose string key spells another of its keys this way, such as a
string key `uint8:41` next to the uint8 key `65`, fails the source when the
query reads `headers`, rather than lose one of the two.

#### Geo topics in SQL

```sql
CREATE TABLE all_payments (
  id BIGINT,
  amount DECIMAL(10, 2),
  origin STRING METADATA VIRTUAL,
  append_time TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
  WATERMARK FOR append_time AS append_time - INTERVAL '10' SECOND
) WITH (
  'connector' = 'iggy',
  'address' = 'localhost:8090',
  'username' = 'iggy',
  'password' = 'iggy',
  'stream' = 'orders',
  'topic' = 'payments',
  'consumer-group' = 'billing',
  'format' = 'json',
  'shadows' = 'true',
  'scan.watermark.idle-timeout' = '30 s'
);

SELECT COALESCE(origin, 'local') AS written_in, COUNT(*) AS payments
FROM all_payments
GROUP BY COALESCE(origin, 'local');
```

The table reads the topic and its shadow topics by the rules of
[Geo topics and shadow topics](#geo-topics-and-shadow-topics): the group
must exist on the topic and on each shadow topic, and one job reads under the
group in one datacenter at a time. A sink writes to a topic of this cluster
only: a sink whose stream is a shadow stream fails when its writer starts,
before it sends anything, because a shadow topic takes no writes. Write to the
geo topic in the datacenter of that origin instead. A user that may not read
the stream skips this check, and the server refuses the send.

#### Watermarks and idleness

Declare the watermark with `WATERMARK FOR` in the DDL. The source takes the
table's watermark strategy, so each partition of each topic generates its own
watermark and Flink takes the lowest. A shadow topic's messages arrive seconds
after those of the topic in this cluster, and a quiet partition or shadow
topic holds event time back. Set `'scan.watermark.idle-timeout'` on the table,
or `table.exec.source.idle-timeout` for the job, so that a partition that
stays quiet that long stops holding the watermark back. Allow for the delay of
the shadow topics in the watermark's bound, or their rows arrive late.

#### Delivery

The source delivers at least once, as the DataStream source does: it stores
the consumer group's external offsets when a checkpoint completes, at any
parallelism, and a restored job reads again the messages emitted after its
checkpoint. Enable checkpointing (`execution.checkpointing.interval`), or the
source stores no offsets. A
message that the format cannot decode fails the job, unless a format option
such as `'json.ignore-parse-errors' = 'true'` skips it.

The sink delivers at least once: it sends its buffer when the buffer is full,
when the flush interval has passed at the next row, and at each checkpoint, so
a checkpoint completes only after the rows before it are sent. A job restored
from a checkpoint can send again the rows after it.

The example `GeoPaymentsSqlJob` in `iggy-flink-examples` counts the payments
of a geo topic per minute and per origin with these tables.

### Building from Source

```bash
cd iggy-connector-flink
./gradlew :iggy-connector-library:build
```

### End-to-end tests

The `e2eTest` task runs the connector in a real Flink cluster against two real
Iggy clusters, with no containers. It is not part of `check`, which only
compiles it. `scripts/run-e2e.sh` prepares everything and runs it, from
`foreign/java`:

```bash
external-processors/iggy-connector-flink/scripts/run-e2e.sh
```

With a server binary and a Flink distribution at hand, run the task directly:

```bash
IGGY_SERVER_BINARY=/path/to/iggy-server FLINK_HOME=/path/to/flink-2.3.0 \
  ./gradlew :iggy-connector-library:e2eTest
```

The script:

1. Builds `iggy-server` from this checkout with `cargo build --release`,
   unless `IGGY_SERVER_BINARY` names a binary.
2. Downloads `flink-2.3.0-bin-scala_2.12.tgz` (about 600 MB) once into
   `~/.cache/iggy-flink-e2e/`, from `dlcdn.apache.org` or `FLINK_MIRROR`,
   and from `archive.apache.org` when the mirror no longer has it. It checks
   the tarball against the SHA-512 that `archive.apache.org` publishes and
   extracts it there, unless `FLINK_HOME` names a distribution.
3. Runs `./gradlew :iggy-connector-library:e2eTest`, which builds the SQL
   bundle, the jar that `flink-sql-connector` publishes, for the cluster's
   `lib/` and a jar with the DataStream test job.

The tests start two single-node clusters, `dc-a` and `dc-b`, that read each
other's geo topics through `fs` buckets, and a Flink cluster with one
JobManager and two TaskManagers from the distribution's scripts, with a
configuration and `lib/` directory of the run's own. They submit SQL jobs with
`sql-client.sh` and the DataStream job with `flink run`, and check what the
jobs write to Iggy topics:

- the SQL source at parallelism 2 reads a geo topic and its shadow once each,
  with the right `origin`, on both TaskManagers,
- the SQL source loses no message when a TaskManager is killed mid-stream,
- the SQL sink at parallelism 2 writes every row of a bounded source once,
- the DataStream source with `withShadows()` at parallelism 2 reads every
  message once,
- a SQL job moved from `dc-a` to `dc-b` resumes there from the positions that
  Iggy carried.

Every process runs under `build/e2e-runs/<time>/`, which keeps the logs, and
is stopped by its PID at the end. A run takes about two minutes once the
server is built and Flink is downloaded. `IGGY_E2E_JAVA_HOME` picks the Java
that runs Flink, the one of the Gradle test JVM by default. Without
`IGGY_SERVER_BINARY` and `FLINK_HOME` the task skips the tests.

## Future Evolution

When Spark connector is added, common code may be extracted to a separate `iggy-connector-common` module. The current structure keeps Flink-first implementation simple while maintaining clear package boundaries for future refactoring.

See [connector_library_placement_deliberation](https://github.com/apache/iggy/discussions/2236#discussioncomment-14702253) for architectural decisions.

## License

Apache License 2.0 - See LICENSE file for details.
