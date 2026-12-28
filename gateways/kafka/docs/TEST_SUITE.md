# Kafka gateway — automated regression test suite

Regression tests live under [`tests/`](../tests/). Run from the workspace root:

```bash
cargo test -p iggy-gateway-kafka
```

## Prerequisites

### Wire fixtures (required for some `api_handler_tests`, `server_e2e_tests`, and `version_firewall_tests` cases)

```bash
./gateways/kafka/scripts/ci-wire-fixtures.sh generate
```

Fixtures are gitignored under `tools/kafka-tool/kafka_messages/`. CI runs the same script
before `rust-gateway` test jobs and removes the directory afterward. Every fixture-dependent
suite goes through `tests/common/fixtures.rs::load_fixture_body_or_skip`, which skips with a
regeneration hint when a fixture is missing, and panics instead when `KAFKA_FIXTURES_REQUIRED=1`
is set (CI sets this) so a broken generation step can't leave a suite green with zero assertions.

### `iggy-server` binary (required for `bridge_iggy_integration_tests`, `sasl_real_server_tests` and every `*_real_bridge_tests` suite)

No fixtures needed, but `iggy-server` has to be built *first* - these suites spawn it directly and
do not build it for you:

```bash
cargo build --package server --bin iggy-server
cargo test -p iggy-gateway-kafka
```

Same prerequisite `core/integration`'s own server-spawning tests already carry (this suite's
`iggy_server_binary()` walks up from its own `env::current_exe()` to find the already-built binary
in the same target directory; neither harness invokes `cargo build` itself). Skipping this step
fails with a clear "binary not found" message naming the build command to run, not a hang or a
silent skip.

### `iggy-gateway-kafka` binary (required for `phase1_e2e_tests`, `cluster_id_real_bridge_tests` and `readiness_real_server_tests`)

`phase1_e2e_tests`, `cluster_id_real_bridge_tests` and `readiness_real_server_tests` spawn the compiled gateway itself, bridged
to a spawned `iggy-server`, so `iggy-server` still needs the manual build step above. `iggy-gateway-kafka` does not: it is this
package's own `[[bin]]`, so `CARGO_BIN_EXE_iggy-gateway-kafka` resolves at compile time and Cargo
builds it automatically as part of `cargo test -p iggy-gateway-kafka`.

```bash
cargo build --package server --bin iggy-server
cargo test -p iggy-gateway-kafka
```

---

## Test files

An exact per-file test count and a full test-name-to-scenario matrix used to live here; both
drifted out of sync with the actual suites more than once as tests were added and consolidated.
Rather than re-derive a snapshot that will drift again, this only lists what each file is for —
`cargo test -p iggy-gateway-kafka -- --list` gives the exact current test names.

Primitive encode/decode and adversarial wire-input coverage (varint, compact strings, tagged
fields, malformed lengths, oversized declared counts) moved with the codec itself: `kafka_protocol`
covers spec-correct decode/encode, and `core/kafka_wire/src/bounds_guard.rs` carries its own inline
`#[cfg(test)]` unit tests for the DoS-bound pre-checks it adds on top. Neither has a corresponding
file under `tests/` anymore.

| File | Suite focus | Depends on fixtures |
| ------ | ------------- | --------------------- |
| [`header_tests.rs`](../tests/header_tests.rs) | Request/response header v1/v2 delegation to `kafka_protocol::messages::ApiKey` | No |
| [`api_handler_tests.rs`](../tests/api_handler_tests.rs) | ApiVersions, Metadata stub, unsupported key/version, `handle_request` dispatch | Partial |
| [`response_negative_tests.rs`](../tests/response_negative_tests.rs) | Error-response encoding and validation for each API | No |
| [`golden_wire_fixtures_tests.rs`](../tests/golden_wire_fixtures_tests.rs) | Byte-exact golden responses (ApiVersions v1, Metadata v0) | No |
| [`fixtures_canary_tests.rs`](../tests/fixtures_canary_tests.rs) | Fails loudly if `KAFKA_FIXTURES_REQUIRED=1` and no `.bin` fixtures exist, so a broken generation step can't leave the fixture-backed suites green-but-empty | Canary only |
| [`version_firewall_tests.rs`](../tests/version_firewall_tests.rs) | Version boundary matrix, unsupported keys, corrupt bodies | Partial |
| [`idempotence_tests.rs`](../tests/idempotence_tests.rs) | `InitProducerId` allocation across every supported version, and the transactional refusals on `InitProducerId`/Produce | No |
| [`broker_advertise_tests.rs`](../tests/broker_advertise_tests.rs) | `BrokerAdvertise::for_listener` parsing and Metadata reflection | No |
| [`server_integration_tests.rs`](../tests/server_integration_tests.rs) | `read_frame` unit-level I/O | No |
| [`consumer_group_tests.rs`](../tests/consumer_group_tests.rs) | `FindCoordinator`/`JoinGroup`/`Heartbeat`/`LeaveGroup`/`SyncGroup`/`DescribeGroups`/`ListGroups` against one shared `GatewayState` with paused time, the permissions that they need, plus two-socket TCP rebalance and leave scenarios | No |
| [`server_e2e_tests.rs`](../tests/server_e2e_tests.rs) | Full `KafkaGateway` TCP round-trips | Partial |
| [`listener_robustness_tests.rs`](../tests/listener_robustness_tests.rs) | TCP listener robustness — framing, pipelining, concurrency, connection limits | No |
| [`observability_tests.rs`](../tests/observability_tests.rs) | The HTTP endpoint of a gateway in-process without a bridge: `/metrics` shows the error codes of a stub Metadata answer per API, the request and latency counts, open connections and readiness. A frame over the size limit, a client close and a Produce body that does not decode each count as their own close cause. A refused request's latency is recorded before the gateway waits for the client to close. A shutdown makes `/ready` answer 503 before the drain ends, while `/live` stays 200 | No |
| [`sasl_tests.rs`](../tests/sasl_tests.rs) | SASL/PLAIN over a socket — full handshake, every refusal path, the delay after a failed login, and the disabled default. Drives a stub verifier implementing `SaslAuthenticator`, so no Iggy server is needed | No |
| [`tls_listener_tests.rs`](../tests/tls_listener_tests.rs) | The `SSL` and `SASL_SSL` listeners over a real socket with certificates minted per test: each listener advertising its own port, a plaintext client refused on the TLS port, SASL inside TLS, client certificates mapped to users through a stub `PrincipalResolver` (`required`, `requested`, unknown user, a subject no rule maps, a failing or hung lookup, `SASL_SSL` asking for no certificate), a multi-MiB response to a slow reader, the handshake budget, certificate reload without a restart, and the startup refusals | No |
| [`kafka_client_e2e_tests.rs`](../tests/kafka_client_e2e_tests.rs) | **Real Kafka clients** against the whole stack: a spawned `iggy-server`, the gateway in-process with a real authenticator, and kcat / the Java tools from containers. With a bridge, kcat writes records, and kcat and the Java consumer read them back through Fetch. Java consumers in one group resume from their commits, across a gateway restart and a member leaving. `kafka-consumer-groups --describe --members` shows the client id and host of a member. `kafka-cluster cluster-id` prints the same id across a gateway restart. Lookups by time resolve through `kafka-get-offsets` (a time, 0, `-3` and a future time), `kafka-consumer-groups --reset-offsets --to-datetime`, and the consumer's `offsetsForTimes` in a probe compiled with the host `javac`. librdkafka and the Java client connect with `security.protocol=SSL` and `SASL_SSL`, and a client certificate admits each as the Iggy user it names. With auto topic creation on, the Java producer sends to a topic nobody created. A Java consumer adds 80 KiB to its subscription and its assignment through its assignor. It fails to join on the default member cap, and with a small subscription the cap refuses its assignment in SyncGroup. It joins with the cap raised. Two gateways list each other, and a Java producer that knows only the first goes on through the second when the first stops. The gateway binary, started with only the Iggy address and password, keeps a default Java producer in order. A relay holds the gateway's sends to Iggy past the Produce deadline. The producer sends its requests in flight again while the first send still runs, and that send lands late. The only suite that can catch a client-compatibility bug, since every other one hand-builds frames | No, but needs Docker, a built `iggy-server` and a host JDK (`javac`) |
| [`readiness_real_server_tests.rs`](../tests/readiness_real_server_tests.rs) | The compiled gateway with `IGGY_KAFKA_HTTP_ADDR` against a real, spawned `iggy-server`. `/ready` answers 200 and `--check-ready` exits 0. Once the server stops, `/ready` answers 503 within 8 s, `--check-ready` fails and `/live` stays 200. Once the server is back on its port, `/ready` answers 200 again. While the gateway waits for Iggy at startup, `/live` answers 200 and `/ready` 503. After SIGTERM, `/ready` answers 503 until the drain ends. A scrape reads each census series | No (needs both binaries - see Prerequisites) |
| [`sasl_real_server_tests.rs`](../tests/sasl_real_server_tests.rs) | `IggyAuthenticator` against a real, spawned `iggy-server`: twice as many logins as a small session table holds all succeed, because each check signs out | No (needs the `iggy-server` binary - see Prerequisites) |
| [`bridge_iggy_integration_tests.rs`](../tests/bridge_iggy_integration_tests.rs) | `IggyBridge` against a real, spawned `iggy-server` — provisioning idempotency, high watermark, credential/connection edge cases, the bridge dialing a TLS-only server over TLS, a client and a SASL login that dial the next known node when the configured one is down, a SASL login that a node refuses and the other nodes of the roster decide, also when the configured address is another name of a node, and the readiness probe that stays reachable through another node when the configured one stops | No (needs the `iggy-server` binary - see Prerequisites) |
| [`list_offsets_real_bridge_tests.rs`](../tests/list_offsets_real_bridge_tests.rs) | ListOffsets (key 2) through the whole handler against a real, spawned `iggy-server`: LATEST, EARLIEST, lookups by time and `MAX_TIMESTAMP`, the `-1` answers, code 3, several partitions looked up by time in one request, and lookups through a relay that holds back the polls of two partitions. There the third partition answers within one poll time, and after that the two stalled ones answer 6 at once | No (needs the `iggy-server` binary - see Prerequisites) |
| [`fetch_real_bridge_tests.rs`](../tests/fetch_real_bridge_tests.rs) | Fetch (key 1) through the whole handler against a real, spawned `iggy-server` — records go in through the Iggy SDK or the Produce handler and come back through `kafka_protocol`'s client decoder, at every version, with codes 0, 1, 3, 6, -1 and 70, paged polls, and the wait. After the only record of 9 partitions expired, a Fetch at offset 1 of each answers no error, also while Iggy does not answer the read that shows the expired record, and LATEST answers 1. A relay holds back the polls of some partitions. The others still answer within one poll time, and the stalled ones then answer 6 at once through a stall longer than any re-check pause. 9 stalled partitions in one request take one poll time, and every client keeps its connection. With replies paced at 1 MiB/s, a 3 MiB record still comes | No (needs the `iggy-server` binary - see Prerequisites) |
| [`produce_real_bridge_tests.rs`](../tests/produce_real_bridge_tests.rs) | Produce (key 0) through the whole handler against a real, spawned `iggy-server` — records go in as Kafka wire bytes and come back through the Iggy SDK, plus one error code per partition. Through a relay that cuts Iggy off, a send that misses its deadline answers 6, and the client's retry stores the batch once. A send behind one in doubt answers 7, and does not count as in doubt itself. A producer on the shared session stays there while one of its sends is in doubt, so its batches keep their order. When the topic of a send in doubt is created again, Iggy refuses each replay of the send, and the producer is free. A batch in doubt that skips one does not hold back the skipped batch. A producer whose second batch overtakes the first one through another gateway gets a 59 without a log start, and each batch is stored once | No (needs the `iggy-server` binary - see Prerequisites) |
| [`create_partitions_real_bridge_tests.rs`](../tests/create_partitions_real_bridge_tests.rs) | CreatePartitions (key 37) through the whole handler against a real, spawned `iggy-server`: a grow appends indices and shows in Metadata's listing, the grow-only rule (37), a missing topic (3), `validate_only`, duplicate names (42), the manual assignment checks (39), the per-request and topic caps, a raised topic cap, the `manage_topics` gate (29), a duplicate answered before authorization (42, then 29 for the rest), two overlapping grows to one count (one 0, one 37), a fixed partition topic (44, `validate_only` too), and v0/v1 requests | No (needs the `iggy-server` binary - see Prerequisites) |
| [`consumer_offsets_real_bridge_tests.rs`](../tests/consumer_offsets_real_bridge_tests.rs) | `__consumer_offsets` with `IGGY_KAFKA_CONSUMER_OFFSETS_TOPIC` on, against a real, spawned `iggy-server`: commits and offset deletions read back through Fetch as Kafka's offset records, a deleted group appends a deletion of each of its offsets and of the group, also when its deletion ends after the request answered, or when the listing missed the topic, an expiry of one offset appends only that one, ListOffsets and Metadata (`is_internal`) serve the topic, Produce, CreatePartitions, DeleteTopics, AlterConfigs and IncrementalAlterConfigs on it answer 17, also with `validate_only`, a relay that holds the topic's sends for 35 s, past two request timeouts, delays no commit and every record then follows in order, and with the option off nothing is listed or written | No (needs the `iggy-server` binary - see Prerequisites) |
| [`describe_log_dirs_real_bridge_tests.rs`](../tests/describe_log_dirs_real_bridge_tests.rs) | DescribeLogDirs (key 35) through the whole handler against a real, spawned `iggy-server`: every topic or the named ones, the bytes Iggy reports for each partition at v1 to v5, and `KAFKA_STORAGE_ERROR` (56) on the log directory once Iggy is gone | No (needs the `iggy-server` binary - see Prerequisites) |
| [`offsets_real_bridge_tests.rs`](../tests/offsets_real_bridge_tests.rs) | OffsetCommit (key 8) and OffsetFetch (key 9) through the whole handler against a real, spawned `iggy-server`: offsets stored as sent, the Iggy external group key, a negative commit as a delete, -1 for nothing committed, a null topic list, a gateway restart ([#3542](https://github.com/apache/iggy/issues/3542) acceptance), code 14 for a name with a dot while a new gateway has not read the shadows yet, and a slow first commit that does not store after a newer commit or deletion, through a relay | No (needs the `iggy-server` binary - see Prerequisites) |
| [`offset_groups_real_bridge_tests.rs`](../tests/offset_groups_real_bridge_tests.rs) | ListGroups (key 16), DescribeGroups (key 15), DeleteGroups (key 42) and OffsetDelete (key 47) through the whole handler against a real, spawned `iggy-server`. A group with offsets and no members is `Empty`, and a live group is listed once. Also the filters, a commit after the last scan, a new gateway, a native Iggy group, and only the live groups once a scan failed with Iggy down. DeleteGroups refuses a group with members, and after they leave deletes it on every topic. Through a relay that holds an Iggy call past its deadline, a commit and a group deletion each keep the other out until the call ends, and past the SDK's 30 s deadline until a replay proves what the call did. A delete that an earlier delete in doubt kept from Iggy lets go of its group. A deletion that ends after its request answered 14 answers 0 to the retry. A topic created again while a deletion waits keeps the group that took the id. A topic created again while a commit waits does not get its offset, with and without Iggy's change log. OffsetDelete keeps the offsets of a topic that a member subscribes to, deletes the others, and finds a group that another gateway committed for since the last scan | No (needs the `iggy-server` binary - see Prerequisites) |
| [`metadata_changes_real_bridge_tests.rs`](../tests/metadata_changes_real_bridge_tests.rs) | The bridge following Iggy's metadata change log against a real, spawned `iggy-server`. A group that one gateway stores a first offset for lists on another within about a second, with no scan client, and a deleted topic takes its groups off the list. A bridge user without `manage_servers` still lists groups through the scan. A permission change and a delete of a user reach the bridge, and over SASL an open connection takes the change and closes once its user is deleted | No (needs the `iggy-server` binary - see Prerequisites) |
| [`coordinator_real_bridge_tests.rs`](../tests/coordinator_real_bridge_tests.rs) | Several in-process gateways sharing their groups through the coordinator log on one real, spawned `iggy-server`: every gateway names the same coordinator for each group and the groups spread over all of them, a stopped coordinator's group goes on at another gateway with its member, generation, offsets and commit metadata, a foreign newer claim stops the coordinator until it claims again and reloads, only the controller creates topics and adds partitions, a controller that loses its place after it read the partition count adds none, a new one waits before it adds any, a gateway that starts, or that has not read yet who took its place, does not act as the controller beside another one, a gateway that knows no controller names -1 and changes no topic, a controller that is gone is replaced also when no gateway can load its log partition, a live owner outside its share stays the coordinator, an owner that counts as gone announces itself at once, without the log a gateway that coordinates no group refuses every group and offset request, each gateway leads every partition, and a restarted gateway loads its groups, also from checkpoints | Needs `iggy-server` |
| [`coordinator_cluster_tests.rs`](../tests/coordinator_cluster_tests.rs) | Three gateways beside a three-node Iggy cluster, one beside each node: the coordinating gateway stops, an Iggy node stops, and each gateway restarts in turn. The member keeps its id and generation through each, and its offsets stay. The first commit of a new group stores an offset for a partition on each node | Needs `iggy-server` |
| [`replication_factor_cluster_tests.rs`](../tests/replication_factor_cluster_tests.rs) | CreateTopics and Metadata on a three-node Iggy cluster. Iggy stores a replication factor of 2 on two nodes, and -1 takes the server default of 3. A factor of 4 gets 38 with the node count, and creates nothing. Metadata v9 lists as many replicas as the factor. With record waits off, a waiting Fetch returns the record of another client at the end of its wait. ListOffsets answers the new `LATEST` right after each write to partitions that one node stores, through two bridges | Needs `iggy-server` |
| [`cluster_failover_tests.rs`](../tests/cluster_failover_tests.rs) | Three compiled gateways with `IGGY_KAFKA_IDEMPOTENT_PRODUCERS=true` run beside a three-node Iggy cluster. An idempotent Java producer and a Java consumer group of two members load them, and bootstrap from the group's coordinator alone. Each gateway restarts in turn with SIGTERM. Each node stops, the metadata primary first, then the primary of the group's coordinator partition. Each gateway stops with its node. The coordinator stops during a rebalance. The coordinator crashes with SIGKILL during a burst of Produce requests: alone, and with its node, which holds the metadata primary. Before the kill, SIGSTOP freezes it until Iggy holds a batch of the burst that the producer has no answer for. Each crash then checks that the producer gets the first such record of each partition acknowledged after the kill, at its stored offset. kcat finds every acknowledged record once, at its acknowledged offset, and no other record, and the group reads each once. Every commit succeeds, and the coordinator returns the last one, the offset after the last record read. The group does not rebalance after it settles. Two gateways answer as coordinator of one group only while it moves, for at most 2 s. Each crash checks its takeover window: 31 to 45 s with the default 36 s session timeout, and 8.6 to 14.6 s with a 9.6 s one. A crash of the metadata primary adds 10 s | No, but needs Docker and a built `iggy-server` |
| [`cluster_id_real_bridge_tests.rs`](../tests/cluster_id_real_bridge_tests.rs) | The cluster id stored in a real, spawned `iggy-server`: one id for every bridge, the first write winning when several start at once, a persisted topic with no expiry or size cap, the id surviving an `iggy-server` SIGKILL, a stored value that is not an id refused, one id per default stream, the compiled gateway binary reporting the same id in Metadata and DescribeCluster across a restart ([#4519](https://github.com/apache/iggy/issues/4519)), and one of several bridged gateways answering `REBOOTSTRAP_REQUIRED` to an ApiVersions v5 request that names another cluster (KIP-1242) | No (needs both binaries - see Prerequisites) |
| [`phase1_e2e_tests.rs`](../tests/phase1_e2e_tests.rs) | [#3539](https://github.com/apache/iggy/issues/3539) acceptance: CreateTopics → Metadata → Produce → ListOffsets over real TCP against the real compiled `iggy-gateway-kafka` binary, bridged to a real spawned `iggy-server`. With `cluster_id_real_bridge_tests.rs` and `cluster_failover_tests.rs`, it is one of the three suites that spawn the gateway as a process rather than calling `KafkaGateway::run` in-process. A gateway started 16 s before its `iggy-server` waits for it and then serves | No (needs both binaries - see Prerequisites) |
| [`geo_topics_tests.rs`](../tests/geo_topics_tests.rs) | Geo topics against two real, spawned `iggy-server` processes, one for each datacenter. `CreateTopics` with `iggy.topic.type=geo` makes a geo topic that keeps its configuration and its partition count, and refuses a name too long for its shadows and an encrypted stream, also with `validate_only`. The other datacenter lists its shadow as `dc-a.orders` in place of an override of that name, keeps a local `dc-a.invoices`, serves the messages that the origin published, and refuses writes to the shadow with code 17. The Admin client example of `GEO_TOPICS.md` (`tests/java/CreateGeoTopic.java`) creates the geo topics, and console clients from containers produce in each datacenter. One group with a pattern subscription reads both logs, moves to the other datacenter without a wait for the logs, and resumes from its commits. An `OffsetFetch` of every topic shows the moved positions first | No, but the last test needs Docker, `apache/kafka:4.4.0` and `javac` |

`tests/common/` holds shared helpers (`certs.rs`, `codec.rs`, `deployment.rs`, `docker_clients.rs`, `fixtures.rs`, `gateway_process.rs`,
`gateways.rs`, `scope.rs`, `server.rs`, `iggy_server.rs`, `poll_relay.rs`, `tcp.rs`, `wire.rs`), compiled per test binary via `#[path]`, not a test binary itself. `certs.rs`
mints a CA, server and client certificates with `rcgen` per test, so nothing in the tree can expire. `codec.rs`
is test-only primitive encode/decode scaffolding for hand-building legacy/adversarial wire shapes
`kafka_protocol`'s spec-correct encoder cannot produce - it is not the gateway's production codec.

---

## Real-client end-to-end suite

`kafka_client_e2e_tests.rs` needs three things the rest of the suite does not: Docker, an
already-built `iggy-server` in the same target directory, and a host JDK 17+ (`javac`) for the
consumer `offsetsForTimes` probe. Missing any of them makes it skip with a printed reason rather
than fail, which is what lets `cargo test -p iggy-gateway-kafka` stay usable without them.

Client containers run with `--pull never`, so pull the images first. Without them the suite
skips and names the missing one. The Java tools come from Kafka 4.4.0, the newest release. One test
runs the tools of 4.0.2, the oldest Kafka 4 release, and one runs the tools of 3.9.2, the newest
Kafka 3 release. Clients 3.9 to 4.3 open ApiVersions at v4, and 4.4 clients open it at v5.

```bash
cargo build --bin iggy-server
docker pull edenhill/kcat:1.7.1
docker pull apache/kafka:4.4.0
docker pull apache/kafka:4.0.2
docker pull apache/kafka:3.9.2
KAFKA_E2E_REQUIRED=1 cargo test -p iggy-gateway-kafka --test kafka_client_e2e_tests
```

`KAFKA_E2E_REQUIRED=1` turns a skip into a failure, mirroring `KAFKA_FIXTURES_REQUIRED`, so a CI
job that means to run these cannot report a pass over zero assertions. Set it there.

The suite runs in its own `kafka_client_e2e` nextest group, capped at one thread, so its spawned
servers are serialized against each other. It is kept apart from the `kafka_bridge` group so the
container-driven tests do not queue behind the bridge tests, and both groups cap their servers'
shard pools, so the two can run alongside each other.

It automates categories S and T of [`MANUAL_TESTING.md`](MANUAL_TESTING.md). Those procedures stay,
because they cover cases a test does not assert, but the load-bearing ones now run in CI.

## Failover suite

`cluster_failover_tests.rs` uses the kcat image, the Kafka 4.4.0 image and `KAFKA_E2E_REQUIRED`, as
the real-client suite does. It skips in the same way. It needs no JDK. Cargo builds the gateway
binary for the test, but `iggy-server` comes from another package, so build it first:

```bash
cargo build --bin iggy-server
docker pull edenhill/kcat:1.7.1
docker pull apache/kafka:4.4.0
KAFKA_E2E_REQUIRED=1 cargo test -p iggy-gateway-kafka --test cluster_failover_tests
```

Each test takes 1 to 3 minutes. It runs in the `kafka_cluster` nextest group, alone on the machine,
so other tests do not change the takeover times it checks. That group also holds
`coordinator_cluster_tests.rs` and `replication_factor_cluster_tests.rs`, so their tests run one at
a time too. Nextest gives each test up to 5 minutes, and a test fails itself at 270 s, so it still
reports its logs. The `ci` profile does not retry a failed one, since a retry hides a race that
fails one run in a few. At its start, a test prints where its logs go. A failed test keeps the logs
of its nodes, gateways and clients.

## Adding new tests

1. **New API key or version range** — update `SUPPORTED_RANGES` in `api.rs`, `SCOPE.md`, and add
   a matching `validate_*_shape` guard function in `bounds_guard.rs` (see its module doc for why).
2. **New decode path** — add a fixture via `kafka-message-gen`, extend `api_handler_tests.rs` or
   `version_firewall_tests.rs`.
3. **New error path** — add to `version_firewall_tests.rs` or `response_negative_tests.rs`.
4. **New TCP behavior** — add to `server_e2e_tests.rs` or `listener_robustness_tests.rs` using
   the helpers under `tests/common/`.
