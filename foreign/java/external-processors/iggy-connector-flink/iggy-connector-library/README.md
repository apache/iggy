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
    implementation("org.apache.iggy:iggy-connector-library:0.6.0")
    compileOnly("org.apache.flink:flink-streaming-java:1.18.0")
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
and the source gives each record the time Iggy appended it, in milliseconds,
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

### Building from Source

```bash
cd iggy-connector-flink
./gradlew :iggy-connector-library:build
```

## Future Evolution

When Spark connector is added, common code may be extracted to a separate `iggy-connector-common` module. The current structure keeps Flink-first implementation simple while maintaining clear package boundaries for future refactoring.

See [connector_library_placement_deliberation](https://github.com/apache/iggy/discussions/2236#discussioncomment-14702253) for architectural decisions.

## License

Apache License 2.0 - See LICENSE file for details.
