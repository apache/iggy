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

The source reads each partition from an offset that it tracks itself, and never
commits on poll. Each checkpoint holds, for each partition, the offset after the
last message that the source emitted. When a checkpoint completes, the source
stores that position as the consumer group's offset.

- A job restored from a checkpoint reads each partition from the checkpoint's
  position. The messages emitted after that checkpoint are read again, so the
  source delivers at least once.
- The consumer group's offset never runs ahead of a completed checkpoint. It
  lags the messages the job has read by up to one checkpoint interval. Without
  checkpointing enabled, the source stores no offsets.
- A job that starts without a checkpoint reads each partition from the consumer
  group's stored offset, or from the start of the partition when the group has
  none.
- Checkpoints written by an older version of the connector are read, and each
  partition resumes from the consumer group's offset, as that version did.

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
