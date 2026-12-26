# Kafka gateway scope — [apache/iggy#3421](https://github.com/apache/iggy/issues/3421)

## Issue #3421 — in scope (this iteration)

A TCP listener on the Kafka wire port. It decodes requests, validates scoped API keys, versions and wire formats, and answers them. With a bridge, Produce, Fetch, ListOffsets, Metadata, CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs and IncrementalAlterConfigs use Iggy.

**Stub semantics (important):** without a bridge, every API answers with a stub. Produce discards
the payload and answers with retriable `NOT_LEADER_OR_FOLLOWER` (6). Fetch and ListOffsets answer 6
too. CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs and
IncrementalAlterConfigs answer `NOT_CONTROLLER` (41), so clients do not believe a topic was
created, deleted or grown, or that configs were read or changed.
OffsetCommit and OffsetFetch answer retriable `COORDINATOR_LOAD_IN_PROGRESS`
(14). Do not read `ec=0` from a stub as durable storage. Produce is the one API that stores records
once you configure a bridge ([#3535](https://github.com/apache/iggy/issues/3535)).

| Deliverable | Status | Location |
| ------------- | -------- | ---------- |
| TCP listener on `127.0.0.1:9093` (configurable), one listener per security protocol with TLS on the `SSL` ones | Done | `src/server.rs`, `src/listener.rs`, `src/tls/`, `src/main.rs` |
| Length-prefixed frame read/write with `max_frame_size` cap | Done | `src/server.rs` |
| Request header v1/v2 auto-detection | Done | `core/kafka_wire/src/header.rs` (delegates to `kafka_protocol::messages::ApiKey`) |
| Version negotiation firewall (`SUPPORTED_RANGES`) | Done | `src/protocol/api.rs` |
| Request decode + stub encode for 7 API keys | Done | `src/protocol/api.rs`, `src/protocol/handlers/` (via the `kafka_protocol` crate) |
| Produce hot path: RecordBatch as opaque `Bytes` | Done | `src/protocol/responses.rs` |
| Pre-decode bounds guard against unbounded allocation | Done | `core/kafka_wire/src/bounds_guard.rs` |
| Graceful errors (corrupt decode, invalid header) | Done | `src/protocol/api.rs`, `src/server.rs` |
| Regression test suite | Done | `tests/` — see [`TEST_SUITE.md`](TEST_SUITE.md) |
| Manual testing procedure | Done | [`MANUAL_TESTING.md`](MANUAL_TESTING.md) |
| Wire fixture tool for manual/integration testing | Done | `tools/kafka-tool/` |

Source of truth for supported ranges: `SUPPORTED_RANGES` in [`src/protocol/api.rs`](../src/protocol/api.rs).

### Governance model

Expand `SUPPORTED_RANGES` only after a key/version pair is manually tested. ApiVersions advertises exactly what the firewall allows.

**Every unsupported-version case closes the connection, for every listed key** - not just above
the encoder max. `kafka_protocol`'s schema floor for each supported message happens to equal
`SUPPORTED_RANGES`' own min today (Produce 3, Fetch 4, ListOffsets 1, Metadata 0, ApiVersions 0,
CreateTopics 2, InitProducerId 0, OffsetCommit 2, OffsetFetch 1, DescribeConfigs 1, AlterConfigs 0, DescribeLogDirs 1, CreatePartitions 0, IncrementalAlterConfigs 0, DescribeCluster 0, and 0 for the five group coordination keys, DescribeGroups and ListGroups), so there is no version below an API's
min that the crate can actually encode a response for either - `unsupported_version_response`
still tries, but the encode attempt fails and the connection closes rather than sending a
malformed body.
**ApiVersions is the sole exception** (KIP-511): out of range still answers with a v0 error body,
because a client probing an unknown server must be able to parse the discovery response before
it knows the server supports flexible encoding.

---

## Supported API keys and versions

| API key | Name | Min version | Max version | Valid versions | Behavior |
| --------- | ------ | ------------- | ------------- | ---------------- | ---------- |
| 18 | ApiVersions | 0 | 5 | 0, 1, 2, 3, 4, 5 | Advertise supported ranges; flexible encoding at v3+. v5 names the cluster and the node that the client wants to reach (KIP-1242), see [Java clients](#java-clients) |
| 3 | Metadata | 0 | 9 | 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 | Decode topic list count; stub broker host from the listener's advertised address or its bound IP; the [cluster id](#cluster-id) from v2; flexible encoding at v9+. Each partition lists as many gateways as replicas as the replication factor of the topic ([`CONFIGS.md`](CONFIGS.md#replicas-in-metadata)). With `IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED=true`, a named missing topic is created as in Kafka (README "Auto topic creation") |
| 0 | Produce | 3 | 9 | 3, 4, 5, 6, 7, 8, 9 | With a bridge: one `send_messages` per partition. Without one: stub returns `NOT_LEADER_OR_FOLLOWER` (6) |
| 1 | Fetch | 4 | 12 | 4, 5, 6, 7, 8, 9, 10, 11, 12 | With a bridge: shared topic probes, paged `poll_messages` per partition with records, wait up to `max_wait_ms` (max 18 s). Without one: stub returns `NOT_LEADER_OR_FOLLOWER` (6) |
| 2 | ListOffsets | 1 | 7 | 1, 2, 3, 4, 5, 6, 7 | With a bridge: LATEST, EARLIEST, a timestamp and, from v7, `MAX_TIMESTAMP` (see `BRIDGE_MAPPING.md`). Without one: stub response |
| 19 | CreateTopics | 2 | 5 | 2, 3, 4, 5 | Decode request; stub returns `NOT_CONTROLLER` (41); `-1` partitions/RF = broker default at every version. Stores `retention.ms`, `retention.bytes`, `segment.bytes` and the replication factor. Accepts any `cleanup.policy`, and a policy without `delete` keeps every record. Accepts any valid value of the keys Iggy ignores, and only the default of `message.timestamp.type`. Accepts `min.insync.replicas` up to the majority of the factor, and `max.message.bytes` up to the largest batch. `flush.messages=1` or `flush.ms=0` makes the topic `persisted`. v5 returns the configs and the replication factor of the new topic. See [`CONFIGS.md`](CONFIGS.md) |
| 20 | DeleteTopics | 1 | 5 | 1, 2, 3, 4, 5 | With a bridge: deletes the Iggy topic, never the backing stream (see `BRIDGE_MAPPING.md`). Without one: stub returns `NOT_CONTROLLER` (41). v6 (topic-id-based) not advertised - this bridge has no topic-id concept |
| 37 | CreatePartitions | 0 | 3 | 0, 1, 2, 3 | With a bridge: adds partitions to the Iggy topic through `create_partitions`; a count at or below the current one answers `INVALID_PARTITIONS` (37). Without one: stub returns `NOT_CONTROLLER` (41). Flexible encoding at v2+ |
| 8 | OffsetCommit | 2 | 9 | 2 … 9 | With a bridge: stores each offset as an Iggy external group offset, and a negative offset deletes it ([`OFFSET_STORAGE.md`](OFFSET_STORAGE.md)). Without one: `COORDINATOR_LOAD_IN_PROGRESS` (14). Flexible encoding at v8+ |
| 9 | OffsetFetch | 1 | 9 | 1 … 9 | With a bridge: reads each offset, -1 when none is stored, and a null topic list reads every topic that holds the group. Without one: 14. Flexible encoding at v6+ |
| 10 | FindCoordinator | 0 | 4 | 0, 1, 2, 3, 4 | Answers "this gateway" for group keys; `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` (53) for the transaction key type, `INVALID_REQUEST` (42) for share; flexible encoding at v3+ |
| 11 | JoinGroup | 0 | 9 | 0 … 9 | Real membership; parks on the group's join barrier; flexible encoding at v6+ |
| 12 | Heartbeat | 0 | 4 | 0, 1, 2, 3, 4 | Refreshes a session; `REBALANCE_IN_PROGRESS` (27) drives a rejoin; flexible encoding at v4+ |
| 13 | LeaveGroup | 0 | 5 | 0, 1, 2, 3, 4, 5 | Removes members, per-member errors from v3; flexible encoding at v4+ |
| 14 | SyncGroup | 0 | 5 | 0, 1, 2, 3, 4, 5 | Relays the leader's assignment blobs; flexible encoding at v4+ |
| 15 | DescribeGroups | 0 | 6 | 0, 1, 2, 3, 4, 5, 6 | Members, assignment and state of groups on this coordinator. A group that is not there but holds offsets in Iggy is `Empty`. Any other missing group is `Dead`, and v6 also returns `GROUP_ID_NOT_FOUND` (69). Flexible encoding at v5+ |
| 16 | ListGroups | 0 | 5 | 0, 1, 2, 3, 4, 5 | Groups on this coordinator, plus the groups that hold offsets in Iggy as `Empty` (see [`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md)). v4+ state filter and v5 type filter. Flexible encoding at v3+ |
| 22 | InitProducerId | 0 | 5 | 0, 1, 2, 3, 4, 5 | A producer id at epoch 0, from Iggy with a bridge. A `transactional_id` gets `UNSUPPORTED_VERSION` (35). Flexible encoding at v2+ |
| 32 | DescribeConfigs | 1 | 4 | 1, 2, 3, 4 | Topic and broker resources. A topic returns every Kafka 4.4 key but `cleanup.policy`. A broker returns a fixed set for this gateway. Flexible encoding at v4. See [`CONFIGS.md`](CONFIGS.md) |
| 33 | AlterConfigs | 0 | 2 | 0, 1, 2 | Replaces the stored `retention.ms` and `retention.bytes`, as Kafka replaces the whole set. Keeps a `segment.bytes` that it leaves out. A `cleanup.policy` without `delete` keeps every record. Flexible encoding at v2. See [`CONFIGS.md`](CONFIGS.md) |
| 35 | DescribeLogDirs | 1 | 5 | 1, 2, 3, 4, 5 | One log directory, `/iggy`, with the bytes Iggy stores for each partition. Every gateway lists every partition, so kminion's topic size is the Iggy size times the gateway count, not the replication factor. A failed Iggy call goes on the log directory. Without `read_servers`: no log directories, and `CLUSTER_AUTHORIZATION_FAILED` (31) from v3. v5 (Kafka 4.4) adds `IsCordoned`, always false, which `core/kafka_wire` writes. Flexible encoding at v2+ |
| 42 | DeleteGroups | 0 | 2 | 0, 1, 2 | With a bridge: deletes a group without members, with its offsets in Iggy. While it has members: `NON_EMPTY_GROUP` (68). When it does not exist: `GROUP_ID_NOT_FOUND` (69). Flexible encoding at v2. v3 adds an error message that `kafka-protocol` cannot encode yet |
| 44 | IncrementalAlterConfigs | 0 | 1 | 0, 1 | Sets and resets `retention.ms` and `retention.bytes`, one operation per entry. A `cleanup.policy` without `delete` keeps every record. `APPEND` and `SUBTRACT` apply only to list keys. Flexible encoding at v1. See [`CONFIGS.md`](CONFIGS.md) |
| 47 | OffsetDelete | 0 | 0 | 0 | With a bridge: deletes offsets of a group. `GROUP_SUBSCRIBED_TO_TOPIC` (86) for a topic that a member subscribes to. See [`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md). v1 is not in a Kafka release |
| 60 | DescribeCluster | 0 | 2 | 0, 1, 2 | The [cluster id](#cluster-id) and the broker Metadata advertises on the same listener. The controller endpoint type gets `MISMATCHED_ENDPOINT_TYPE` (114) and an unknown one `UNSUPPORTED_ENDPOINT_TYPE` (115). `cluster_authorized_operations` stays unset, so a Java client reads it as null. Flexible encoding at every version |

A request is accepted when `min_version ≤ api_version ≤ max_version` for that API key. Any other version for a listed key closes the connection (ApiVersions excepted - see Governance model above).

Any unlisted API key also closes the connection. The gateway declines to define a response for a key it does not advertise, and a conforming client never sends one: it reads ApiVersions first and the key's absence is what stops the request. (`kafka-protocol`'s `broker` feature does ship response schemas for keys this gateway leaves unlisted, so the reason is a deliberate refusal, not an encoding limit.)

### Valid versions reference (by API key)

Use this table when configuring clients or generating wire fixtures with `kafka-message-gen`.

| API key | Name | Valid versions (inclusive range) | Flexible wire encoding from |
| --------- | ------ | ---------------------------------- | ---------------------------- |
| 0 | Produce | 3–9 | v9 |
| 1 | Fetch | 4–12 | v12 |
| 2 | ListOffsets | 1–7 | v6 |
| 3 | Metadata | 0–9 | v9 |
| 8 | OffsetCommit | 2–9 | v8 |
| 9 | OffsetFetch | 1–9 | v6 |
| 10 | FindCoordinator | 0–4 | v3 |
| 11 | JoinGroup | 0–9 | v6 |
| 12 | Heartbeat | 0–4 | v4 |
| 13 | LeaveGroup | 0–5 | v4 |
| 14 | SyncGroup | 0–5 | v4 |
| 15 | DescribeGroups | 0–6 | v5 |
| 16 | ListGroups | 0–5 | v3 |
| 18 | ApiVersions | 0–5 | v3 |
| 19 | CreateTopics | 2–5 | v5 |
| 20 | DeleteTopics | 1–5 | v4 |
| 22 | InitProducerId | 0–5 | v2 |
| 32 | DescribeConfigs | 1–4 | v4 |
| 33 | AlterConfigs | 0–2 | v2 |
| 35 | DescribeLogDirs | 1–5 | v2 |
| 37 | CreatePartitions | 0–3 | v2 |
| 42 | DeleteGroups | 0–2 | v2 |
| 44 | IncrementalAlterConfigs | 0–1 | v1 |
| 47 | OffsetDelete | 0 | never |
| 60 | DescribeCluster | 0–2 | v0 |

### Java clients

Java clients from Kafka 3.0 to 3.8 open ApiVersions at v3. Clients from 3.9 to 4.3 open it at
v4, and 4.4 clients open it at v5. The gateway serves each of these versions, so no client asks
again at a lower version (KIP-511). CI runs the Java clients of Kafka 3.9.2, 4.0.2 and 4.4.0.

v5 adds the cluster and the node that the client wants to reach (KIP-1242). Java clients from
4.4 and franz-go from 1.22.0 send them. A v5 request that names only one of the two gets
`INVALID_REQUEST` (42), as from a Kafka 4.4 broker. If the node or the cluster is not this
gateway's, the gateway answers `REBOOTSTRAP_REQUIRED` (129). The client then starts again from its
bootstrap servers. Gateways without the bridge each draw their own cluster id, so when
`IGGY_KAFKA_BROKERS` lists several of them, the gateway compares only the node.

`kafka-protocol` 0.18 stops at ApiVersions v4, so `iggy_kafka_wire::api_versions` decodes the two
v5 fields. The v5 response has no new field, so the v4 encoder writes it.

### Cluster id

Metadata v2+ and DescribeCluster report one id, so `kafka-cluster.sh cluster-id`, Connect and
Confluent REST Proxy see a cluster instead of a null one. It is a Kafka-shaped id: 16 random
bytes in unpadded URL-safe base64, 22 characters. Like Kafka's `Uuid.randomUuid`, the gateway
never mints one that contains `-`, but it reads a stored one that does. A stored id must be
exactly that form: padding, other lengths, a spelling with non-zero trailing bits and Kafka's
two reserved ids (all zeros, and `AAAAAAAAAAAAAAAAAAAAAQ`) are refused.

With a bridge, the id lives in Iggy and never changes. It is the first message of topic
`cluster_id` in stream `<default stream>.meta` (`kafka.meta` by default), a one-partition topic
with durability `persisted`, no expiry and no size cap. The default `replicated` durability acks
before the write reaches stable storage, and a single-node Iggy that crashes then drops the id.
At startup the gateway reads the earliest message. If the partition is empty it writes a new id
and reads again, so gateways that start at once all report whichever message landed first. A
stored message that is not an id stops the gateway at startup instead of being reported.
Deleting the stream or the topic makes the next start a new cluster. To keep the id of an
existing Kafka cluster, send it as the first message of that topic before the first start.

The gateway warns at startup when the topic is not `persisted`, has an expiry, a size cap or
other than one partition, or no longer starts at offset 0, and keeps running. Expiry and size cap
can be fixed in place with an `UpdateTopic`. Durability and partitions need the topic recreated
and the id sent back as its first message, with every gateway stopped first: one that starts
while the topic is empty stores a new id. The check needs `read_topics` on the stream, and is
skipped with an info log without it. A topic mapping override into
`<default stream>.meta` is refused, and so is a default stream whose `.meta` name is longer than
Iggy's 255-byte limit.

On the start that stores the id, the bridge's Iggy user needs `manage_streams` if
`<default stream>.meta` is missing, `manage_topics` on it if the topic is missing, then
`send_messages` and `poll_messages` on it. Every later start only polls. A user scoped to the
default stream fails at startup with an error that names the stream and the permission. Instead
of widening it, an operator can create the stream and the topic (one partition, durability
`persisted`) and grant the user `poll_messages` and `send_messages` on the stream: the bridge
creates only what it finds missing.

Without a bridge, nothing is stored: the id is random and lasts as long as the process.

---

## Unsupported API keys (foundation)

All API keys not listed above close the connection (see Governance model above) - none receives an `UNSUPPORTED_VERSION` response. Examples not in this foundation scope:

| API key | Name | Notes |
| --------- | ------ | ------- |
| 17 | SaslHandshake | Implemented on `SASL_PLAINTEXT` and `SASL_SSL` listeners, advertised only there ([`AUTHENTICATION.md`](AUTHENTICATION.md)) |
| 29 | DescribeAcls | Implemented on listeners that name a principal: the SASL ones, and `SSL` with client certificates; advertised only there ([`ACL_MAPPING.md`](ACL_MAPPING.md)) |
| 36 | SaslAuthenticate | Implemented on `SASL_PLAINTEXT` and `SASL_SSL` listeners, advertised only there ([`AUTHENTICATION.md`](AUTHENTICATION.md)) |
| 24, 25, 26, 28 | AddPartitionsToTxn, AddOffsetsToTxn, EndTxn, TxnOffsetCommit | Transactions - not supported, see below |
| 23, 27, 30, 31, 34, 38 to 41, 43, 45, 46, 48 to 59, 61+ | `OffsetForLeaderEpoch`, `WriteTxnMarkers`, `CreateAcls`/`DeleteAcls`, etc. | Later issues |
| 21 | DeleteRecords | Not advertised on purpose, see below |
| 68 | ConsumerGroupHeartbeat | KIP-848 protocol, opt-in via `group.protocol=consumer`; the 4.0 default is still `classic` |

Full reference for future phases: [`kafka_api_keys_reference.md`](kafka_api_keys_reference.md).

### Transactions

Transactions are not supported and are not planned. There is no last stable offset, no abort
marker, and nothing that could make `read_committed` mean anything, so accepting a transactional
write would deliver an aborted transaction's records to every consumer.

Three things enforce that, in the order a client meets them:

1. **AddPartitionsToTxn (24), AddOffsetsToTxn (25), EndTxn (26) and TxnOffsetCommit (28) stay out
   of `SUPPORTED_RANGES`**, so ApiVersions never advertises them and a conforming client never
   sends one. This is the primary gate: the Java client's `NodeApiVersions.latestUsableVersion`
   throws and `NetworkClient.doSend` keeps the request off the wire; librdkafka's four request
   builders return `__UNSUPPORTED_FEATURE`, which is fatal there.
2. **InitProducerId (22) with a `transactional_id`** answers `UNSUPPORTED_VERSION` (35), so a
   producer that got past step 1 fails before it can open a transaction. Terminal on the Java
   client, whose `InitProducerIdHandler` treats any unrecognised code as fatal. Not terminal on
   librdkafka, which retries 35 here indefinitely; librdkafka is stopped by step 1 instead, and
   [`IDEMPOTENCE.md`](IDEMPOTENCE.md) records why that matters when FindCoordinator is advertised.
3. **Produce with a non-empty `transactional_id`** answers `UNSUPPORTED_VERSION` (35) per
   partition, so a raw client that skipped both earlier gates still cannot write transactional
   records. Under `acks=0` there is no response to carry 35, so the connection is closed
   instead, the same way a Kafka broker answers an `acks=0` produce error.

An idempotent (non-transactional) producer is unaffected: it gets a producer id, and each of its
batches lands once unless `IGGY_KAFKA_IDEMPOTENT_PRODUCERS=false`. See
[`IDEMPOTENCE.md`](IDEMPOTENCE.md).

### DeleteRecords is not advertised ([#3547](https://github.com/apache/iggy/issues/3547))

DeleteRecords (21) asks a broker to drop everything below an offset and to answer with the
partition's new low watermark. Iggy cannot do either honestly:

- It deletes whole segments only (`SegmentClient::delete_segments`), so a trim to an offset inside
  a segment would delete less than asked or more than asked.
- It exposes no log-start offset, the same gap that makes ListOffsets answer `EARLIEST` with `0`
  (see the ListOffsets entry under Phase 2 below). A reported low watermark would be contradicted
  by the next ListOffsets call.

Leaving the key out of ApiVersions is how the Kafka protocol says a broker does not support an
API, and it is the better answer than a stub. A client checks the advertised keys before sending,
so `Admin.deleteRecords()` fails at once with `UnsupportedVersionException` and librdkafka with
`RD_KAFKA_RESP_ERR__UNSUPPORTED_FEATURE`, without a request ever reaching the gateway. A stub
could answer `UNSUPPORTED_VERSION` or `POLICY_VIOLATION` per partition, the latter being what a
real broker returns for a compacted topic. But it would advertise an API that fails on every
partition, add a decode and encode path for it, and make ApiVersions claim a capability that does
not exist.

Real support needs Iggy to expose a log-start offset that segment deletion and retention both
advance. Its internal delete watermark (`deleted_up_to_offset`) is neither readable by clients
nor moved by retention. That is the same core change the ListOffsets `EARLIEST` gap needs, and DeleteRecords can follow it.

---

## Architecture (three layers)

| Layer | #3421 | Description |
| ------- | ------- | ------------- |
| **1 — Wire framing** | In scope | `server.rs` — custom, zero-copy frame I/O; `header.rs` delegates version selection to `kafka_protocol::messages::ApiKey` |
| **2 — Request/response codecs** | Partial | Decode/encode via the `kafka_protocol` crate (broker feature only) for 25 keys; `bounds_guard.rs` pre-validates against unbounded allocation before handing a frame to the crate; stub responses except InitProducerId and the consumer-group keys, and Produce, Fetch, ListOffsets, Metadata, CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs, IncrementalAlterConfigs and DescribeLogDirs with a bridge |
| **3 — Iggy bridge** | Produce, Fetch, ListOffsets, Metadata, CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs, IncrementalAlterConfigs and DescribeLogDirs wired | `bridge/` module (connection, topic mapping, provisioning, high watermark, `topic_target` + `send_records`, `probe` + `poll`). Produce ([#3535](https://github.com/apache/iggy/issues/3535)), Fetch ([#3536](https://github.com/apache/iggy/issues/3536)), ListOffsets ([#3537](https://github.com/apache/iggy/issues/3537)), Metadata ([#3534](https://github.com/apache/iggy/issues/3534)), CreateTopics ([#3538](https://github.com/apache/iggy/issues/3538)), DeleteTopics ([#3546](https://github.com/apache/iggy/issues/3546)), CreatePartitions ([#4520](https://github.com/apache/iggy/issues/4520)), DescribeConfigs and AlterConfigs call it |

---

## TODO — post-#3421 (architecture review backlog)

Items from the [hybrid architecture review](https://github.com/apache/iggy/discussions/3252) and maintainer feedback. **Not part of #3421.**

### Phase 2 — Iggy bridge

[#3533](https://github.com/apache/iggy/issues/3533) landed the bridge module itself; the items
below it are still open for the issues that build on top of it.

- [x] Add `bridge/` module (`iggy_bridge`) - connection lifecycle, topic mapping, provisioning,
      high watermark, error mapping. See [README.md](../README.md#iggy-bridge-3533).
- [x] Produce → `send_messages` ([#3535](https://github.com/apache/iggy/issues/3535)) - one call
      per partition, base offset from the send confirmation, one error code per partition. See
      [README.md](../README.md#produce-3535).
- [x] Produce: `IggyClient` pool, one client per producer, so a producer's batches land in order.
      See [README.md](../README.md#concurrency-ceiling) and [IDEMPOTENCE.md](IDEMPOTENCE.md).
- [ ] Produce: write keyed records' header TLVs into one buffer (`records::to_iggy`). Benchmark
      first. Keep Iggy's TLV layout and the 100 KB header check.
- [ ] Produce: skip the second batch CRC pass (`records::preflight`) only if profiling shows it
      matters. A corrupt header must still answer 87.
- [ ] Produce stub, `acks=0`: close the connection when the request names a partition, as Kafka
      does. v0-2 needs the counts read from the raw body.
- [ ] Fetch → `poll_messages` ([#3536](https://github.com/apache/iggy/issues/3536)).
- [x] Idempotent `ensure_stream_and_topic()` (create-if-not-exists) - `src/bridge/iggy_bridge.rs`,
      exercised end-to-end in `tests/bridge_iggy_integration_tests.rs`.
- [x] Real CreateTopics ([#3538](https://github.com/apache/iggy/issues/3538)): with
      `IGGY_KAFKA_BRIDGE_ENABLED=true`, creates the Iggy stream/topic through
      `IggyBridge::create_kafka_topic` - an atomic create-or-report-exists call, not a separate
      existence read followed by an idempotent create (that sequence has a TOCTOU window: two
      concurrent requests for the same new name could both observe "doesn't exist yet" and both
      receive `NONE`, when Kafka guarantees exactly one caller does).
      `src/protocol/handlers/create_topics.rs`, `tests/create_topics_real_bridge_tests.rs`. With
      the bridge off, the stub from #3421 answers `NOT_CONTROLLER` (41) as before.
  - Every occurrence of a duplicate topic name within one request is rejected with
    `INVALID_REQUEST` (42) and nothing is created for it, matching real Kafka
    (`ControllerApis.createTopics`) rather than creating the first occurrence and reporting the
    rest as already existing. As in Kafka, this comes before the authorization.
  - A manual partition `assignments` list combined with an explicit `num_partitions`/
    `replication_factor` is rejected with `INVALID_REQUEST` (42) even when the count agrees with
    `assignments.len()` - real Kafka's own `ReplicationControlManager` treats the two as mutually
    exclusive inputs, not independently-checked values that happen to agree.
  - A manual assignment's own partition indices are checked too, not just its length:
    `ERROR_INVALID_REPLICA_ASSIGNMENT` (39) for a duplicate index or one that isn't exactly
    `0..assignments.len()` - `{5: [...], 7: [...]}` has the right length for a 2-partition topic
    but names neither partition `0` nor `1`, matching real Kafka's own
    `ReplicationControlManager.createTopic` key-set validation.
  - `IggyError::RequestAlreadyApplied` (the SDK's reconnect path replayed a write that already
    committed) maps to `NONE`, not the `UNKNOWN_SERVER_ERROR` catch-all - the operation did
    succeed, and a Java client treats `UNKNOWN_SERVER_ERROR` as non-retriable. Special-cased
    locally in `create_topics.rs`, not in the shared `BridgeError -> Kafka error code` mapping
    every handler's error path goes through: "the write already applied" is a write-only fact,
    and a read (Metadata, ListOffsets) reaching this variant has no write to have applied.
  - `error_message` on a rejected topic never re-embeds the topic name `CreatableTopicResult.name`
    already carries - `BridgeError::InvalidKafkaTopicName`'s `Display` does, so using it directly
    would roughly double the response cost per invalid name, for free (name validation runs before
    any bridge I/O).
  - `IggyBridge::get_kafka_topic` no longer probes `get_stream` separately before `get_topic` -
    `get_topic` already answers `Ok(None)` when the stream itself is missing, so the probe was a
    second round trip to learn something the one call already told it.
  - Bridge fan-out is bounded independently of `bounds_guard`'s `MAX_REQUEST_ELEMENTS` (4,096,
    still a pre-decode ceiling, not a usability one): a duplicate name never reaches the bridge at
    all (rejected up front, see above), a request naming more than 100 distinct topics
    (`IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST`, a repeated name counting once) is rejected
    outright (`POLICY_VIOLATION`, no bridge call for any of them), and the
    request's own wire `timeout_ms` (clamped to `[1s, 30s]`) now bounds the whole handler's
    aggregate bridge work, not just decoded and discarded - a deadline that fires answers every
    topic `REQUEST_TIMED_OUT` rather than continuing to hold the shared lockstep `IggyClient`.
  - With SASL on, the authenticated principal must hold `manage_topics` - without it every topic
    in the request that no other entry repeats fails `TOPIC_AUTHORIZATION_FAILED` (29) and nothing
    is created. With SASL off there is no principal to check, and the request is not gated here.
- [x] Real DeleteTopics ([#3546](https://github.com/apache/iggy/issues/3546)): with
      `IGGY_KAFKA_BRIDGE_ENABLED=true`, deletes the Iggy topic through
      `IggyBridge::delete_kafka_topic`. `src/protocol/handlers/delete_topics.rs`,
      `tests/delete_topics_real_bridge_tests.rs`. With the bridge off, the stub answers
      `NOT_CONTROLLER` (41), matching CreateTopics' own stub convention.
  - **Never deletes the backing Iggy stream**, even when the delete leaves it with no topics in
    it. `TopicMapping::resolve` sends every unmapped Kafka topic to the same `default_stream`
    (`ensure_stream_and_topic`'s own doc comment flags the identical sharing risk for create), so
    a stream this call happens to empty may still be the live home for a different Kafka topic a
    moment later - there is no way to tell the two cases apart from here, and real Kafka itself
    has no analogous container object for a `DeleteTopics` to clean up. See
    [`BRIDGE_MAPPING.md`](BRIDGE_MAPPING.md).
  - Per-topic results are independent: one missing or invalid name in a batch does not block an
    existing, validly-named topic elsewhere in the same request from being deleted.
  - A name repeated within one request is rejected outright for every occurrence
    (`INVALID_REQUEST`, 42, no bridge call for any occurrence), the same choice `CreateTopics`
    makes for a repeated topic name: real Kafka's `ControllerApis.deleteTopics` answers
    `INVALID_REQUEST` "Duplicate topic name" for every occurrence and deletes nothing, rather
    than a first-occurrence-wins split that would let an `AdminClient` caller observe a delete it
    never got a clean per-name answer for. As in Kafka, this comes before the authorization.
  - Same bridge-fan-out bounds as CreateTopics: a request naming more than 100 topic names
    (`IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST`) is rejected outright (`POLICY_VIOLATION`, no
    bridge call for any of them), and the wire
    `timeout_ms` (clamped to `[1s, 30s]`) bounds the whole handler's aggregate bridge work. The
    deadline is checked before each name's own bridge call starts, not only inside the
    `timeout_at` wrapping it - `timeout_at` polls its inner future before it checks the delay, so
    a deadline that already passed would otherwise still start a real delete.
  - With SASL on, the authenticated principal must hold `manage_topics` - without it every name
    that appears once in the request fails `TOPIC_AUTHORIZATION_FAILED` (29) and
    `delete_kafka_topic` is never called. With SASL off there is no principal to check, and the
    request is not gated here.
  - v6 (the `topics: Vec<DeleteTopicState>`, topic-id-based shape) is not advertised - this bridge
    has no concept of a Kafka topic id, only the Kafka-side name `TopicMapping` resolves.
- [x] Real CreatePartitions ([#4520](https://github.com/apache/iggy/issues/4520)): with
      `IGGY_KAFKA_BRIDGE_ENABLED=true`, grows the Iggy topic through
      `IggyBridge::create_kafka_partitions`. `src/protocol/handlers/create_partitions.rs`,
      `tests/create_partitions_real_bridge_tests.rs`. With the bridge off, the stub answers
      `NOT_CONTROLLER` (41), matching CreateTopics' own stub convention. v0-v3, the whole range
      Kafka serves.
  - Grow only, as Kafka: a `count` at or below the current partition count answers
    `INVALID_PARTITIONS` (37) with the `KRaft` controller's own text and changes nothing. Iggy appends the new
    partitions after the current last index, so every existing Kafka partition index keeps
    naming the same Iggy partition and no stored record moves.
  - Iggy's `create_partitions` takes the number to add, with no expected current count, and the
    Kafka request the number to reach, so each topic is read before it is written. On one
    gateway, the read and the write run behind `GatewayState::partition_growth`, held by a task
    that outlives a cancelled request, so two `CreatePartitions` that read the same count cannot
    both add. `CreateTopics` and `DeleteTopics` take the same lock around their writes, so
    nothing on this gateway deletes or recreates the topic in between.
  - After the write the topic is read again. `NONE` only when it is the same Iggy topic (id and
    creation time) at exactly the requested count. A topic deleted or recreated in between
    answers `UNKNOWN_TOPIC_OR_PARTITION` (3), a count moved by someone else `INVALID_PARTITIONS`
    (37).
  - An Iggy reply of `RequestTooOld` means the SDK resent a write Iggy had already run and whose
    reply aged out. The topic is read once more: the requested count answers `NONE`, an
    unchanged one `REQUEST_TIMED_OUT` (7) with "timed out waiting for Iggy; no partitions were
    added", anything else the same verdict as after any other write.
  - Only refusals that prove nothing changed (a missing stream or topic, `Unauthorized`,
    `TooManyPartitions`, `PartitionsLimitReached`, `PartitionResizeDisabled`,
    `PartitionIdSpaceExhausted`, `TransientNotAccepted`, an invalid name or count) answer at
    once. Every other write error (a bridge timeout, `TransientNotCommitted`, a dropped
    connection, anything unexpected) has an unknown outcome and keeps the lock while the count
    is re-read, until 20 s after the write started, so the next request sees it if it
    committed. The client gets retriable `REQUEST_TIMED_OUT` (7) with "timed out waiting for
    Iggy; the partitions may have been added". A write still uncommitted after that can commit
    later, and a retry that read the old count adds again. A count that moved to anything else
    also ends the wait, and this write may still land on top of it.
  - The write never starts past the request's deadline, so the lock is held at most 50 s after
    the request that took it arrived (30 s request ceiling plus 20 s). `CreateTopics`,
    `DeleteTopics` and other `CreatePartitions` on this gateway wait behind it up to their own
    deadline, then answer retriable `REQUEST_TIMED_OUT` (7). The Java admin client does not
    retry that code per topic: the caller sees a `TimeoutException` and must retry.
  - The lock is per gateway process. With the coordinator log, only the controller adds
    partitions. It makes sure of its place again after the topic read, right before its first
    write, within 5 s. A new controller answers `NOT_CONTROLLER` (41) for its first 25 s, which is
    those 5 s and the 20 s above. So both never add to the same count.
  - **Known limitation:** several gateways without the coordinator log, or Iggy clients calling
    `create_partitions` directly, can still both add to the same count and overshoot it. So can a
    write that Iggy applies more than 20 s after it started. The check after the write reports the
    mismatch, but the extra partitions stay. The follow-up is a server-side expected count (grow
    to N) on Iggy's `create_partitions`.
  - `validate_only` runs every check, including the topic read and the fixed partition count
    check, and skips only the write.
  - A manual `assignments` list must hold one entry per new partition, each naming this
    gateway's node id once, else `INVALID_REPLICA_ASSIGNMENT` (39). Iggy
    cannot take a placement, so a valid list changes nothing about the write, but a list this
    gateway cannot honor is refused rather than answered `NONE`.
  - More than 1000 partitions added to one topic in one request answers `INVALID_REQUEST` (42)
    locally, the same code Iggy's own `TooManyPartitions` maps to, so `validate_only` sees it
    too. A topic created with a fixed partition count (`PartitionResizeDisabled`), a node at
    `metadata.partitions_max` (`PartitionsLimitReached`) and a topic with no partition ids left
    (`PartitionIdSpaceExhausted`) all answer `POLICY_VIOLATION` (44).
  - The 1000 cap is per topic, so one request can add up to 100 topics x 1000 partitions at the
    default topic cap. Iggy's
    `metadata.partitions_max` defaults to 0 (unlimited, `core/server/config.toml`). Set it
    before exposing the gateway to clients you do not control.
  - Same topic cap as CreateTopics: more than 100 distinct topics
    (`IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST`) is `POLICY_VIOLATION` for
    every entry. A repeated name is answered first, before authorization, as Kafka's
    `ControllerApis` does: one `INVALID_REQUEST` result per repeated name with "Duplicate topic
    name.", and nothing grown for it. The wire `timeout_ms` (clamped to `[1s, 30s]`) bounds each
    topic's own bridge work with the deadline checked before each call starts.
  - With SASL on, the authenticated principal must hold `manage_topics`, as for CreateTopics,
    DeleteTopics and AlterConfigs - without it every topic fails `TOPIC_AUTHORIZATION_FAILED` (29) and
    nothing is written.
- [x] Document partition mapping in [`BRIDGE_MAPPING.md`](BRIDGE_MAPPING.md):
  - Iggy partitions are **0-based** (same as Kafka) — direct `partition_id` mapping, no offset conversion
  - Kafka consumer groups do **not** map onto Iggy consumer groups. Assignment stays client-side, and Iggy's group registry is used as an offset key only ([`OFFSET_STORAGE.md`](OFFSET_STORAGE.md))
  - `Partitioning::partition_id(index)` on every Produce. A Kafka producer resolves the partition before it builds the request, so `Partitioning::balanced()` has no trigger there. The `-1` default-partition-count case belongs to CreateTopics
- [x] Real Metadata topic/partition data ([#3534](https://github.com/apache/iggy/issues/3534)):
      with `IGGY_KAFKA_BRIDGE_ENABLED=true`, a named lookup answers from
      `IggyBridge::get_kafka_topic` (`UNKNOWN_TOPIC_OR_PARTITION` if not found) and a null
      topics array ("all topics") answers from `IggyBridge::list_kafka_topics` - the target of
      every configured `TopicMapping` override plus every other topic in the default stream, so
      an Iggy stream this bridge has no mapping rule pointing at is never listed (nothing a Kafka
      client ever named). Every reported partition names this gateway (`IGGY_KAFKA_NODE_ID`, 1 by
      default) as leader, replica and ISR. With `IGGY_KAFKA_BROKERS`, the broker list names the
      other gateways too. `src/protocol/handlers/metadata.rs`,
      `src/bridge/iggy_bridge/topics.rs` (`get_kafka_topic`/`list_kafka_topics`),
      `tests/metadata_real_bridge_tests.rs`. With the bridge off, the stub from #3421 reports
      every requested topic unknown, as before.
  - Fixed alongside: the stub's `decode_topics` collapsed a null topics array ("all topics") and
    an explicit empty one (`Some(vec![])`, "these zero topics") to the same `Vec::new()` - the
    real path's `decode_requested_topics` keeps `Option<Vec<_>>` so the two aren't conflated.
    Also: at `api_version == 0` an explicit empty array is folded into "all topics" too, matching
    Kafka's own `isAllTopics()` rule (`topics == null || (topics.isEmpty() && version == 0)`) -
    there is no v0 wire shape for "cluster info only, zero topics" (that distinct shape, KIP-4's
    `describeCluster()`, starts at v1).
  - `get_kafka_topic` shares its implementation with CreateTopics' own existence check above -
    both need "does this Kafka-side name resolve to a real Iggy topic," so this bridge exposes one
    method returning the SDK's own `TopicDetails`, not two narrower, independently-maintained
    lookups.
  - The response-size cap above only covers the "all topics" and per-name-expansion cases. A
    named lookup is separately bounded on the request side: names repeated in one request are
    deduped up front to one response entry, not just one bridge round trip - real Kafka answers a
    topic named twice in one request with one response entry, and re-expanding to match the
    request would let a handful of repeats of one large topic name amplify a response sized off
    the repeat count instead of the distinct count. No cap on distinct names: `bounds_guard`'s
    `MAX_REQUEST_ELEMENTS` (4,096) is still the pre-decode ceiling, but `IggyBridge::get_kafka_topics`
    batches by the *stream* each name resolves to rather than paying one round trip per name, so
    the real bridge cost is bounded by distinct streams involved (config-time-bounded), not by
    how many names the client asks about. A per-name cap here previously permanently broke a
    long-lived Java producer once its `ProducerMetadata`'s cumulative tracked-topic set - resent
    in full on every refresh - crossed the cap: every later request answered every topic
    `INVALID_REQUEST`, and the producer had no way to shrink its own tracked set to recover. The
    whole lookup's aggregate bridge work still runs under a fixed 20s wall-clock deadline
    (`Metadata` carries no `timeout_ms` field in any version, unlike `CreateTopics`, so this cannot
    be client-honored) - a deadline that fires answers every name `REQUEST_TIMED_OUT` rather than
    continuing to hold the shared lockstep `IggyClient`.
  - The "all topics" path is server-driven, not client-count-driven, so it has no distinct-topic
    cap - only the response-size projection applies there, and it **truncates** rather than
    closes on overflow: `list_kafka_topics()`'s result is trimmed to as many whole topics (in
    listing order) as `max_frame_size` allows. Closing instead, as the named-lookup path still
    does, would make every all-topics Metadata call - the bootstrap/refresh shape both librdkafka
    and the Java client use - fail identically and permanently once the cluster's total partition
    count crosses the trip point, since that size is the catalog's own, not anything the
    requesting client chose or can shrink.
- [x] Several gateways as brokers (`IGGY_KAFKA_BROKERS`): Metadata lists every live gateway.
      With the coordinator log, a hash of each partition names its leader, the owner of log
      partition 0 is the controller, and each group has one coordinator that another gateway
      takes over when it stops (#4515, `docs/CONSUMER_GROUPS.md`). Without it, each gateway
      leads every partition it reports.
- [x] Broker endpoints by client network (`IGGY_KAFKA_BROKERS_BY_CLIENT_CIDR`). Metadata, DescribeCluster and FindCoordinator return endpoints for the longest matching prefix on the listener, or its default endpoints if no prefix matches.
- [x] librdkafka / `kcat` trailing bytes on all-topics Metadata requests (#4828, #4299):
      librdkafka 2.x's `rd_kafka_MetadataRequest0` in `src/rdkafka_request.c` reserves a 4-byte
      `i32` array count placeholder (`rd_kafka_buf_write_arraycnt_pos`) for `TopicArrayCnt`.
      When requesting all topics (`total_topic_cnt == 0`) at flexible versions (`ApiVersion >= 9`),
      it keeps 0 without calling `rd_kafka_buf_finalize_arraycnt`, leaving 4 zero bytes where
      a 1-byte compact array varint null (`0x00`) was expected and failing to compact the buffer by
      3 bytes. Real Kafka brokers accept this because their request parser does not reject
      unconsumed bytes at the end of the frame. Resolved via `decode_metadata_guarded` in
      `iggy_kafka_wire::codec`, which tolerates up to 3 unconsumed zero bytes specifically for
      flexible all-topics Metadata requests while preserving strict bounds validation and
      exhaustive decoding everywhere else.
- [x] Real ListOffsets ([#3537](https://github.com/apache/iggy/issues/3537)): with
      `IGGY_KAFKA_BRIDGE_ENABLED=true`, `LATEST` answers from `IggyBridge::partition_probes`, and in
      a cluster also from the node that takes the partition's writes (`IggyBridge::partition_end`).
      A partition that reads as empty gets one read of offset 0, because its only record can be
      expired (`IggyBridge::written_end`). `EARLIEST` answers `0`. A timestamp answers the first
      record Iggy appended at or after it, and `MAX_TIMESTAMP` (v7) the last record
      ([#4516](https://github.com/apache/iggy/issues/4516)); `BRIDGE_MAPPING.md` has the difference
      from Kafka on `CreateTime` topics. `src/protocol/handlers/list_offsets.rs`,
      `tests/list_offsets_real_bridge_tests.rs`. With the bridge off, the stub from #3421 answers
      `NOT_LEADER_OR_FOLLOWER` (6) as before.
  - `EARLIEST = 0` is real *only* for a partition this bridge has never had retention trim: Iggy
    tracks no rolling low-watermark distinct from partition creation, so once a partition is
    old enough for retention to purge its first segment, `0` names a log-start offset that no
    longer exists - a real consumer with `auto.offset.reset=earliest` seeks into a hole. Not
    fixable client-side; needs the bridge to expose a real start offset. Fetch at an offset in
    that hole reads from the oldest kept message, so the consumer skips the gap. If none is kept,
    Fetch serves no records until the next write.
  - Bridge fan-out is bounded independently of `bounds_guard`'s `MAX_REQUEST_ELEMENTS` (4,096, still
    a pre-decode ceiling, not a usability one): topic entries sharing a name are deduped to one
    topic probe before any bridge work starts, and every topic gets that probe whatever its
    partitions ask for. Repeated (topic, partition, timestamp) entries share one lookup. A request
    naming more than 100 distinct topics resolves the first 100 and answers the rest
    `REQUEST_TIMED_OUT` (retriable) with no bridge call at all, so a client that retries only its
    still-erroring topics narrows below the cap on its own. The whole request's aggregate bridge
    work runs under one 20s wall-clock deadline (`ListOffsets` carries no `timeout_ms` field in any
    version this gateway supports, so this is a fixed ceiling, not a client-honored one), applied
    per topic rather than once around the whole batch: a topic already resolved when the deadline
    arrives keeps its real answer, and the not-yet-started topics answer `REQUEST_TIMED_OUT`. The
    lookups by time, and those of `LATEST` in a cluster or on a partition that reads as empty, run
    up to 8 at once, each with the time of a Fetch poll. They start only in the first 2 s, and the
    request waits no longer for them. One with no answer by then answers `REQUEST_TIMED_OUT`, so
    stalled partitions leave time for the rest. A partition that stalls answers
    `NOT_LEADER_OR_FOLLOWER` with no lookup, as in Fetch.
- [x] Fetch → `poll_messages` ([#3536](https://github.com/apache/iggy/issues/3536)): with
      `IGGY_KAFKA_BRIDGE_ENABLED=true`, shared topic probes, paged polls per partition with
      records, and a wait of up to `max_wait_ms` (max 18 s) when there are none. Only codes the
      Java consumer handles go out. See [README.md](../README.md#fetch-3536),
      `src/protocol/handlers/fetch.rs`, `tests/fetch_real_bridge_tests.rs`.
- [ ] Fetch: pick skip or quarantine for a stored message the gateway cannot map. Today the
      consumer stops at it, and Fetch reads it at most once per `max_wait_ms`. See [`BRIDGE_MAPPING.md`](BRIDGE_MAPPING.md#provenance).
- [ ] Real Metadata topology (brokers, partitions, leaders) backed by Iggy state

### `kafka-protocol` crate adoption — superseded, done differently

This TODO originally proposed a selective, feature-gated adoption (`kafka-protocol-cold`)
alongside the hand-rolled `requests.rs`/`responses.rs` codecs, keeping custom code for the
Produce/Fetch hot paths. That hybrid approach was not taken: `kafka_protocol` (broker feature
only) now decodes/encodes every supported message type wholesale, and the hand-rolled
`codec.rs`/`requests.rs` were deleted. RecordBatch bytes stay opaque (`Option<Bytes>`, never
decoded) on the Produce/Fetch hot paths, preserving the one property this TODO was protecting.
`bounds_guard.rs` covers the DoS-bound gap the crate itself leaves open (see Governance model
above).

- [x] Offset-related consumer-group API keys (8, 9) - see Phase 3 below
- [ ] Real Metadata topology

### Phase 3 — Consumer groups (~7 API keys)

Coordination ([#3541](https://github.com/apache/iggy/issues/3541)) has landed:
[`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md).

Offset persistence design ([#3540](https://github.com/apache/iggy/issues/3540)):
[`OFFSET_STORAGE.md`](OFFSET_STORAGE.md).

- [x] FindCoordinator (10), JoinGroup (11), Heartbeat (12), SyncGroup (14) -
      [#3541](https://github.com/apache/iggy/issues/3541); LeaveGroup (13) -
      [#3543](https://github.com/apache/iggy/issues/3543); see [`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md)
- [x] DescribeGroups (15), ListGroups (16) -
      [#3548](https://github.com/apache/iggy/issues/3548); see [`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md)
- [x] OffsetCommit (8), OffsetFetch (9) - [#3542](https://github.com/apache/iggy/issues/3542);
      offsets live in Iggy, see [`OFFSET_STORAGE.md`](OFFSET_STORAGE.md)
- [x] DeleteGroups (42), OffsetDelete (47) - [#4511](https://github.com/apache/iggy/issues/4511);
      see [`CONSUMER_GROUPS.md`](CONSUMER_GROUPS.md)

### Phase 3+ — Auth, admin, tuning

InitProducerId and idempotent producers
([#3545](https://github.com/apache/iggy/issues/3545)): [`IDEMPOTENCE.md`](IDEMPOTENCE.md).

- [x] InitProducerId (22) allocates a producer id so a stock idempotent producer starts; a
      transactional request is refused
- [x] Write each batch of an idempotent producer once, with `IGGY_KAFKA_IDEMPOTENT_PRODUCERS=true`
      ([#4513](https://github.com/apache/iggy/issues/4513)). Iggy partitions keep the producer state

Authentication design ([#3549](https://github.com/apache/iggy/issues/3549)):
[`AUTHENTICATION.md`](AUTHENTICATION.md).

- [x] SASL/PLAIN (17, 36), opt-in via `IGGY_KAFKA_SASL_ENABLED`, credentials verified against Iggy.
      Kept out of `SUPPORTED_RANGES` on purpose: the connection loop routes both keys through the
      SASL state machine before dispatch, so a gateway with the feature off advertises neither key
      and answers either one with `ILLEGAL_SASL_STATE` (34) and an empty mechanism list, keeping the
      connection rather than closing it as an unlisted key would. Enabling it later therefore cannot
      silently widen what an unauthenticated client may send. SCRAM is ruled out by Iggy's
      credential storage, not deferred
- [x] `DescribeAcls` (29), rendering the authenticated principal's Iggy permissions as Kafka ACL
      bindings ([`ACL_MAPPING.md`](ACL_MAPPING.md)). Read only: `CreateAcls` (30) and `DeleteAcls`
      (31) are not implemented and not advertised
- [x] TLS on the gateway listener ([#4510](https://github.com/apache/iggy/issues/4510)):
      Kafka-style listeners, one per security protocol, each advertising its own address;
      rustls with certificate reload; client certificates mapped to Iggy users through
      `ssl.principal.mapping.rules` on an `SSL` listener; TLS on the bridge's own hop to Iggy.
      Acting as the mapped user on the data plane is
      [#4518](https://github.com/apache/iggy/issues/4518)
- [ ] Tune `max_frame_size` per workload (Kafka defaults: ~1 MiB produce, ~50 MiB fetch; current default 8 MiB)
- [ ] Target **~15–20 API keys** total for a functional bridge — not all 74+ admin keys

### Open questions (ask maintainers before Phase 2)

- [X] Repo placement: `gateways/kafka/` in [apache/iggy](https://github.com/apache/iggy) vs separate proxy repo (affects workspace deps and CI)
- [ ] Confirm bridge dependency strategy ([Discussion #3081](https://github.com/apache/iggy/discussions/3081), [#3252](https://github.com/apache/iggy/discussions/3252))
