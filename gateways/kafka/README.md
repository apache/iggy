# Kafka gateway (`iggy-gateway-kafka`)

Foundation layer for [apache/iggy#3421](https://github.com/apache/iggy/issues/3421): a TCP listener on the Kafka wire port that decodes requests and validates scoped API keys and versions. With a bridge, Produce, Fetch, ListOffsets, Metadata, CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs and IncrementalAlterConfigs use Iggy. InitProducerId and consumer group coordination work with or without one.

> **Stub warning:** with the bridge on (the default), Produce, Fetch, ListOffsets, Metadata,
> CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs and
> IncrementalAlterConfigs use Iggy. With `IGGY_KAFKA_BRIDGE_ENABLED=false`, those ten are stubs:
> Produce, Fetch and ListOffsets answer retriable `NOT_LEADER_OR_FOLLOWER` (6), CreateTopics,
> DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs and IncrementalAlterConfigs answer
> `NOT_CONTROLLER` (41), and Metadata reports every requested topic unknown. **CreateTopics,
> DeleteTopics, CreatePartitions and both alter APIs run as the bridge's own Iggy user**: with the
> bridge on and `IGGY_KAFKA_SASL_ENABLED` off (the default), any client that can reach this port
> can create topics (up to 1000 partitions each), grow them by up to 1000 partitions per topic per
> request (100 topics per request, `IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST`), delete topics and
> their data, or lower a topic's
> `retention.ms` or `retention.bytes` far enough that the cleaner drops sealed segments, deleting
> data. With
> `IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED=true` and no listener that names principals, any client
> that reaches this port can also create topics just by naming them in a `Metadata` request. When
> the connection has a principal (SASL, or a client certificate mapped to an Iggy user),
> `CreateTopics`, `DeleteTopics`, `CreatePartitions`, `AlterConfigs`, `IncrementalAlterConfigs` and `Metadata`
> auto-creation additionally require it to hold a global `manage_topics` or `manage_streams`.
> Without it, nothing is written, created or deleted. Every topic of these requests, and every
> missing topic that a `Metadata` request would create, fails with `TOPIC_AUTHORIZATION_FAILED` (29).
> A topic name that one of the five admin requests repeats gets `INVALID_REQUEST` (42) instead. On
> the two alter requests, a resource of another type gets the code of that type: 30 for a group, 31
> for a broker, a broker logger or client metrics, and 42 for any other type.
> Produce and Fetch read and write
> as the bridge's Iggy user. DeleteGroups and OffsetDelete also run as that user. When no listener
> names a principal, any client can delete committed offsets. When one does (SASL, or client
> certificates), they also require a global `manage_topics` or `manage_streams`, and without it
> they answer `GROUP_AUTHORIZATION_FAILED` (30). To commit offsets to a topic, such a principal
> needs a read or manage permission. It can be global on topics or streams, or on the topic's
> stream, or on the topic. Iggy needs the same from a user that creates a consumer group. Without
> it, its commits there answer `GROUP_AUTHORIZATION_FAILED` (30), also to a group that exists.
> Without such a permission on any topic, a principal cannot join a group either
> ([docs/CONSUMER_GROUPS.md](docs/CONSUMER_GROUPS.md)).
> **Upgrade note:** before this, `poll_messages` alone was enough to join a group and to commit.
> Grant such a principal a read permission before you upgrade. Iggy's `metadata.partitions_max`
> defaults to 0 (unlimited), so set it before exposing the gateway. See
> [docs/SCOPE.md](docs/SCOPE.md).
>
> InitProducerId does real work too. With the bridge, Iggy builds the producer id, and each partition writes each batch of an idempotent producer once (`IGGY_KAFKA_IDEMPOTENT_PRODUCERS`, on by default). Without the bridge, the gateway allocates the id, so a stock idempotent producer still starts.
>
> Consumer group coordination is not a stub either: `FindCoordinator`, `JoinGroup`, `Heartbeat`,
> `LeaveGroup`, `SyncGroup`, `DescribeGroups` and `ListGroups` are real, with real membership,
> rebalances, graceful leave, session expiry and admin views of that membership
> ([docs/CONSUMER_GROUPS.md](docs/CONSUMER_GROUPS.md)). `kafka-consumer-groups.sh --list` and
> `--describe` use those views. With the bridge on, they also show a group whose consumers stopped,
> as `Empty`, while it holds offsets. The default `--describe` then prints each committed offset
> and its lag. `--delete` deletes such a group with its offsets, and `--delete-offsets` deletes
> single offsets. With the bridge off, the default `--describe` gets `COORDINATOR_LOAD_IN_PROGRESS`
> (14) from OffsetFetch (API key 9), and Metadata reports every topic unknown, so a consumer joins
> a group and is assigned 0 partitions.
> With the bridge on, OffsetCommit and OffsetFetch keep each group's offsets in Iggy, so a group
> resumes from its last commit, also after a gateway restart
> ([docs/OFFSET_STORAGE.md](docs/OFFSET_STORAGE.md)). Every Iggy server must run a build with the
> external group consumer kind ([#4392](https://github.com/apache/iggy/pull/4392)) before the first
> commit. In a partly upgraded cluster, one commit can make a partition stop committing.

## Defaults changed after 0.2.0

Two defaults changed, so that a gateway with only the Iggy address and password keeps a stock
Kafka producer in order:

| Variable | 0.2.0 | Now |
| --- | --- | --- |
| `IGGY_KAFKA_BRIDGE_ENABLED` | `false` (stub mode) | `true`. Stub mode needs `false`, and warns |
| `IGGY_KAFKA_IDEMPOTENT_PRODUCERS` | `false` | `true` |

With the bridge on, the gateway needs `IGGY_KAFKA_IGGY_PASSWORD` and an Iggy address that it can
reach. Without them, it exits at start. In a container, the default address `127.0.0.1:8090` is
the container itself. For stub mode, set `IGGY_KAFKA_BRIDGE_ENABLED=false`.

SASL stays off by default. So with the bridge on, every client that reaches the port acts as the
bridge's Iggy user (see the warning at the top). Turn on SASL, or keep the port private.

Before you upgrade the gateway, upgrade every Iggy client that polls its topics to the 0.10.0
release. In that release, the Rust SDK is 0.12.0, the Python SDK 0.10.0, the CLI 0.15.0 and the
connectors runtime 0.6.0. Builds from before that release refuse a batch that carries a
producer. Builds of the C++,
PHP and Swift SDKs from before it refuse such a batch too. If you cannot upgrade a client, set
`IGGY_KAFKA_IDEMPOTENT_PRODUCERS=false`.

Offsets now expire in a deployment with the coordinator log, which is on by default with
`IGGY_KAFKA_BROKERS`. The offsets of a group without members go 7 days after its last commit or
after its last member left, whichever is later. The new `IGGY_KAFKA_OFFSETS_RETENTION_MINUTES` sets
the time. A gateway without the log keeps them, as 0.2.0 did.

`IGGY_KAFKA_TOPIC_RETENTION_MS` is new. While it is unset, a topic that the gateway creates keeps
its records forever, as in 0.2.0, and the gateway warns at startup.

`IGGY_KAFKA_AUTO_CREATE_TOPICS_PARTITIONS` now sets more than the partitions of an auto-created
topic. It is the former name of the new `IGGY_KAFKA_TOPIC_PARTITIONS`, Kafka's `num.partitions`.
In 0.2.0, a `CreateTopics` with `num_partitions=-1` created 1 partition whatever the variable
held. Now it creates that many, so a deployment that sets the variable to 6 gets 6 partitions
where it got 1.

The six `IGGY_KAFKA_MAX_*` variables of [Limits](#limits-4530) are new. Their defaults are the
caps of 0.2.0.

## Run

```bash
IGGY_KAFKA_IGGY_PASSWORD=<root password> cargo run -p iggy-gateway-kafka
```

The gateway connects to Iggy at `127.0.0.1:8090` as the user `iggy`. Without
`IGGY_KAFKA_IGGY_PASSWORD`, it exits at start. To run it without Iggy, in stub mode, set
`IGGY_KAFKA_BRIDGE_ENABLED=false`.

Changing the password of the bridge's Iggy user ends the bridge's sessions, and the gateway signs in only with `IGGY_KAFKA_IGGY_PASSWORD`, which Iggy now refuses. Requests that need the bridge fail until the gateway restarts. To rotate the password, change it in Iggy, then restart each gateway with the new `IGGY_KAFKA_IGGY_PASSWORD`. Kafka clients reconnect on their own.

Default bind: a `PLAINTEXT` listener on `127.0.0.1:9093`. Environment variables:

| Variable | Default | Description |
| --- | --- | --- |
| `IGGY_KAFKA_LISTENERS` | unset | Kafka-style listener list, `PROTOCOL://ip:port` entries separated by commas, one per security protocol: `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`. An IPv6 address is bracketed: `SSL://[::1]:9094`. Takes precedence over `IGGY_KAFKA_BIND_ADDR`, which the image bakes in and which is ignored with a warning. Refused beside `IGGY_KAFKA_ADVERTISED_HOST`, `IGGY_KAFKA_ADVERTISED_PORT` (advertise through `IGGY_KAFKA_ADVERTISED_LISTENERS` instead) and `IGGY_KAFKA_SASL_ENABLED` (the listener protocols say where SASL runs). See [Listeners and TLS](#listeners-and-tls-4510) |
| `IGGY_KAFKA_ADVERTISED_LISTENERS` | bind address of each listener | `PROTOCOL://host:port` per listener, the address clients are pointed back at. An IPv6 host is bracketed: `SSL://[2001:db8::1]:9094`. Required for any listener bound to `0.0.0.0`/`::` |
| `IGGY_KAFKA_BIND_ADDR` | `127.0.0.1:9093` | Single-listener form: TCP address to listen on |
| `IGGY_KAFKA_ADVERTISED_HOST` | bind IP | Single-listener form: hostname/IP clients use to reach this broker (required when binding to `0.0.0.0`/`::`) |
| `IGGY_KAFKA_ADVERTISED_PORT` | bind port | Single-listener form: port advertised in Metadata responses |
| `IGGY_KAFKA_TLS_CERT_FILE` | unset | PEM certificate chain for every `SSL` and `SASL_SSL` listener, leaf first. Required when one exists, refused when none does |
| `IGGY_KAFKA_TLS_KEY_FILE` | unset | PEM private key for the certificate (PKCS#8, PKCS#1 or SEC1) |
| `IGGY_KAFKA_TLS_CLIENT_AUTH` | `none` | Kafka's `ssl.client.auth`: `none`, `requested` or `required`. Applies to `SSL` listeners, where a verified client certificate names the Iggy user. A `SASL_SSL` listener never asks for a client certificate, Kafka's default there. Refused without an `SSL` listener |
| `IGGY_KAFKA_TLS_CLIENT_CA_FILE` | unset | PEM roots client certificates must chain to. Required with `requested` or `required`, refused with `none` |
| `IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES` | `DEFAULT` | Kafka's `ssl.principal.mapping.rules`, turning a client certificate's subject into an Iggy username. Only with client authentication on an `SSL` listener |
| `IGGY_KAFKA_TLS_RELOAD_INTERVAL_SECS` | `60` | How often the certificate, key and client CA files are re-read; a change goes live for new connections without a restart. `0` never re-reads them |
| `IGGY_KAFKA_MAX_CONNECTIONS` | `1024` | Maximum concurrent connections per listener before new ones are rejected. Each listener has its own allowance, so idle clients on one cannot lock clients out of another. Open connections can therefore reach the number of listeners times this value; size the file-descriptor limit (`ulimit -n`) for that |
| `IGGY_KAFKA_MAX_FRAME_SIZE` | `8388608` | Maximum accepted request frame size in bytes |
| `IGGY_KAFKA_IDLE_TIMEOUT_SECS` | `600` | Seconds a connection may sit idle before the next frame's length prefix arrives |
| `IGGY_KAFKA_READ_TIMEOUT_SECS` | `15` | Seconds allowed to read a frame body once its length prefix arrives |
| `IGGY_KAFKA_WRITE_TIMEOUT_SECS` | `10` | Seconds allowed to write a response frame |
| `IGGY_KAFKA_SHUTDOWN_DRAIN_TIMEOUT_SECS` | `25` | Seconds graceful shutdown waits for in-flight connections before abandoning them. The bridge then signs its Iggy clients out, 5 s at most |
| `IGGY_KAFKA_INSTANCE_ID` | `IGGY_KAFKA_NODE_ID`, else `0` | This gateway's number among the gateways fronting one Iggy cluster. Without the bridge, it is the high half of every producer id `InitProducerId` hands out, so give every gateway its own value. With the bridge, Iggy builds the ids, and this value does not change them. Unset, it follows `IGGY_KAFKA_NODE_ID`. A single gateway can leave both unset. |
| `IGGY_KAFKA_NODE_ID` | `1` | This gateway's broker id in Metadata, 0 to 65535. Beside each Iggy node, use that node's replica id. Required with `IGGY_KAFKA_BROKERS` |
| `IGGY_KAFKA_BROKERS` | unset | Every gateway in front of the Iggy cluster, this one included, as `id@host:port` entries separated by commas. With several listeners, one `id@PROTOCOL://host:port` entry per gateway and listener. Give every gateway the same list. See [Several gateways](#several-gateways-4515) |
| `IGGY_KAFKA_BROKERS_BY_CLIENT_CIDR` | unset | Broker endpoints by client network. For each listener, the gateway selects the longest matching prefix or uses the listener's default endpoints. See [Client networks](#client-networks) |
| `IGGY_KAFKA_COORDINATOR_LOG` | Unset: on with `IGGY_KAFKA_BROKERS` and the bridge, else off | Share the consumer groups through the coordinator log in Iggy (`true` or `false`). Needs the bridge, and `manage_servers` on the bridge's Iggy user. With `true`, a gateway whose bridge user lacks `manage_servers` does not start. Unset, it runs without the log and warns. Only the log keeps commit times, so a gateway without it never expires offsets. Setup tries again for up to 60 s while Iggy does not answer. See [Several gateways](#several-gateways-4515) |
| `IGGY_KAFKA_OFFSETS_RETENTION_MINUTES` | `10080` (7 days) | The Kafka setting `offsets.retention.minutes`: how long the offsets of a group without members stay after its last commit, or after its last member left when that is later. The gateway then deletes them in Iggy and in the coordinator log. Give every gateway the same value. Without the coordinator log, also when the gateway falls back to running without it, the gateway refuses the variable, because only the log keeps commit times. See [docs/OFFSET_STORAGE.md](docs/OFFSET_STORAGE.md#limits) |
| `IGGY_KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `3000` | Kafka's `group.initial.rebalance.delay.ms`: how long a brand-new group waits for more members before its first generation completes, so consumers that start together land in one generation. A group is dropped once it empties, so a consumer that restarts alone pays the delay again on every restart. `0` completes the first join at once, as Kafka allows. See [docs/CONSUMER_GROUPS.md](docs/CONSUMER_GROUPS.md#capacity-caps) |
| `IGGY_KAFKA_BRIDGE_ENABLED` | `true` | Connect the Iggy bridge at startup. `false` is stub mode: every API answers with its stub, the gateway stores nothing and warns, and the `IGGY_KAFKA_IGGY_*` variables below are read by nothing. If Iggy does not answer, startup tries again 1 s after each failed connect, for up to 60 s, and then the gateway stops. A wrong password or a missing permission stops it at once. It never falls back to stubs. |
| `IGGY_KAFKA_SASL_ENABLED` | `false` | Single-listener form: require SASL/PLAIN before serving any other API (`true` or `false`, nothing else). With `IGGY_KAFKA_LISTENERS`, a `SASL_PLAINTEXT` or `SASL_SSL` listener says the same |
| `IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS` | `15` | Seconds an unauthenticated connection may sit between frames. Waiting for an authentication slot and the verification itself each get this budget, the verification's starting once it holds a slot. Separate from the 10-minute idle timeout that applies once authenticated |
| `IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS` | `4` | Credential checks the gateway runs at once, across all connections. The credential cache also runs at most this many Argon2 jobs at once, about 19 MiB each. A job keeps its place until it ends. A check that goes to Iggy costs a password hash on an Iggy shard, and it waits at the sign-in gate, which runs 4 Iggy dials at once. A check that times out frees its slot while its hash keeps running inside Iggy |
| `IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS` | `300` | Seconds a SASL login that succeeded answers later logins of the same username and password, with no new Iggy login. A password change, a revoke, a rename or a permission change of the user ends it within 2 s. The replication lag of the Iggy node that the bridge reads adds to that. A gap in Iggy's metadata change log ends it too, as does the end of the bridge's reads of that log. The connections that the cache admitted then close at their next request, so that their clients sign in again. When no read of the bridge reached the end of that log in the last 2 s, they also close at their next request. The cache works only while the bridge reads that log, which needs `manage_servers` on the bridge's user. Without the log, every connection logs in to Iggy. The cache keeps an Argon2id hash of the password, never the password. `0` turns the cache off. Refused without a SASL listener or the bridge. See [docs/AUTHENTICATION.md](docs/AUTHENTICATION.md#verification-and-the-credential-cache) |
| `IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED` | `false` | Kafka's `auto.create.topics.enable`: a `Metadata` lookup of a missing topic creates it ([Auto topic creation](#auto-topic-creation)). Needs `IGGY_KAFKA_BRIDGE_ENABLED=true`. Off by default, unlike Kafka |
| `IGGY_KAFKA_TOPIC_PARTITIONS` | `1` | Kafka's `num.partitions`: the partitions of each topic created without a count, by auto-creation or by a `CreateTopics` that sends `-1`. At most 1000. The broker `DescribeConfigs` reports it as `num.partitions`, so a client can read the count before the topic exists. Needs `IGGY_KAFKA_BRIDGE_ENABLED=true`. Give every gateway the same value |
| `IGGY_KAFKA_AUTO_CREATE_TOPICS_PARTITIONS` | unset | The former name of `IGGY_KAFKA_TOPIC_PARTITIONS`. It still sets the same count, with auto-creation on or off. The gateway refuses to start when the two names hold different counts |
| `IGGY_KAFKA_HTTP_ADDR` | unset (the image sets `0.0.0.0:9096`) | IP and port of the HTTP endpoint of `/metrics`, `/ready` and `/live`. Unset means no endpoint. It has no authentication, so bind it where only a scraper and an orchestrator reach it. See [Metrics and health](#metrics-and-health) |
| `IGGY_KAFKA_MAX_GROUPS` | `1000` | Consumer groups this gateway holds at once. The cap applies to new groups, so a gateway that takes over groups can hold more. A new group past the cap gets `COORDINATOR_NOT_AVAILABLE` (15, retriable). Give every gateway the same value. See [Limits](#limits-4530) |
| `IGGY_KAFKA_MAX_MEMBERS_PER_GROUP` | `1000` | Members of one group, as Kafka's `group.max.size`, at most 4096. A new member past the cap gets `GROUP_MAX_SIZE_REACHED` (81). Give every gateway the same value |
| `IGGY_KAFKA_MAX_TOTAL_MEMBERS` | `10000` | Members of all groups together. The cap applies to new members, so a gateway that takes over groups can hold more. A new member past the cap gets `COORDINATOR_NOT_AVAILABLE` (15). Give every gateway the same value |
| `IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES` | `65536` | Bytes of one member in a JoinGroup, and of each assignment in a SyncGroup. A JoinGroup counts the metadata of every protocol it lists, one for each assignor, with their names, the protocol type and the instance id. A larger one gets `INVALID_REQUEST` (42). A large Kafka Streams application can need more. Give every gateway the same value |
| `IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES` | `4194304` | Largest member list that the leader of a group gets in its JoinGroup response, in bytes. The list holds the id, instance id and subscription of each member. A member that makes it larger gets `GROUP_MAX_SIZE_REACHED` (81). Give every gateway the same value |
| `IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST` | `100` | Topics that one CreateTopics, CreatePartitions, DeleteTopics, DescribeConfigs, AlterConfigs or IncrementalAlterConfigs request can name, at most 4096. A repeated name counts once, except in DeleteTopics. A larger request gets `POLICY_VIOLATION` (44) for each resource and changes nothing. One request also holds at most 4096 array elements, so a request with nested entries reaches fewer topics. See [Limits](#limits-4530). Give every gateway the same value |

## Metrics and health

With `IGGY_KAFKA_HTTP_ADDR` set, the gateway serves three paths over HTTP:

| Path | Answer |
| --- | --- |
| `/metrics` | Prometheus metrics in the OpenMetrics text format: requests, latency and error codes per Kafka API, connections per listener and closed connections per cause, slot use, Produce sends in doubt, consumer groups, and the coordinator partitions that the gateway serves |
| `/ready` | 200 while the listeners accept and the bridge reaches Iggy. 503 with the reason while the gateway starts, while it drains at shutdown, and from about 5 s after it loses Iggy |
| `/live` | 200 while the process answers. Iggy out of reach does not change it |

The endpoint starts before the bridge connects, so an orchestrator sees the gateway live and not
ready while it waits for Iggy. `iggy-gateway-kafka --check-ready` and `--check-live` ask `/ready`
or `/live` at `IGGY_KAFKA_HTTP_ADDR` and exit 0 on 200, for a container health check.

Each closed Kafka connection is counted by its cause. A cause that someone must act on, such as an
oversized frame, a timeout or a failed login, logs at warn, at most 5 lines per cause each 10 s. A
client that closes its connection logs at debug. See [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md)
for every metric, the readiness rules and the causes.

## Docker image

CI publishes [`apache/iggy-kafka-gateway`](https://hub.docker.com/r/apache/iggy-kafka-gateway)
for `linux/amd64` and `linux/arm64`, using the same publishing rules as the Iggy server and
connectors runtime:

| Tag | Publishing rule |
| --- | --- |
| `edge` | Rolling build refreshed by successful publishing after affected changes merge to `master`. It can lag after a failed publish run. |
| `<version>` | Version from `gateways/kafka/Cargo.toml`. Stable releases are published manually; new prereleases can be published automatically. |
| `latest` | Updated only by a manual stable release. |

CI treats only versions containing `-edge` or `-rc` as prereleases, such as `0.2.0-edge.1`
or `0.2.0-rc.1`.

```bash
docker pull apache/iggy-kafka-gateway:edge
```

With the image's default listener, set `IGGY_KAFKA_ADVERTISED_HOST` to a host reachable by
Kafka clients. See [Run](#run). The bridge is on by default, so also set the Iggy address and
password. Without them, the gateway exits at start. In the container, the default address
`127.0.0.1:8090` is the container itself:

```bash
docker run --rm -p 9093:9093 \
  -e IGGY_KAFKA_ADVERTISED_HOST=127.0.0.1 \
  -e IGGY_KAFKA_IGGY_ADDR=<iggy host>:8090 \
  -e IGGY_KAFKA_IGGY_PASSWORD=<iggy password> \
  apache/iggy-kafka-gateway:edge
```

For stub mode, set `IGGY_KAFKA_BRIDGE_ENABLED=false` in place of the two Iggy variables. The
[Compose quick start](#quick-start-docker-compose) sets both the advertised address and the bridge
configuration.

The image runs as user and group 10001, and the gateway writes no file, so a read-only root file
system works. It exposes 9093 (Kafka) and 9096 (`/metrics`, `/ready`, `/live`, set by
`IGGY_KAFKA_HTTP_ADDR`). Its `HEALTHCHECK` runs `iggy-gateway-kafka --check-live`, so a tool that
restarts unhealthy containers does not restart every gateway while Iggy is down. Use
`--check-ready` where a dependency must wait for Iggy, as `docker-compose.yml` does.

Upgrading from an image before 0.2.1:

- The gateway runs as user 10001, not root. A TLS key or certificate bind-mounted from the host
  must be readable by that user. A root-only `0600` key stops the gateway at startup. Kubernetes
  and Docker secret mounts are not affected.
- The image no longer has `nc`. A health check that runs `nc -z` stays unhealthy. Run
  `/iggy-gateway-kafka --check-ready` instead.

On Kubernetes, the [`iggy-kafka-gateway` chart](../../helm/charts/iggy-kafka-gateway) runs N gateways
as a StatefulSet beside an Iggy server or cluster, with probes on `/live` and `/ready`.

## Quick start (Docker Compose)

The fastest way to see a Kafka client talk to Iggy: two containers, no local Rust toolchain to
build them. (Reading the record back below uses `docker compose exec`, not a local build either.)

```text
                    Kafka wire (TCP 9093)              Iggy wire (TCP 8090)
  kcat / librdkafka  ─────────────────────▶  gateway  ─────────────────────▶  iggy-server
  (your Kafka client)                    iggy-gateway-kafka                  (real broker)
```

```bash
cd gateways/kafka
docker compose up --build
```

By default, `iggy-server` pulls the prebuilt `apache/iggy:edge` image,
so only `iggy-gateway-kafka` compiles from source. Its Dockerfile mounts a cargo registry/target
cache, so a first run costs one real compile and every run after reuses it, even across a source
change elsewhere in the workspace. Testing a local `iggy-server` change: comment out `image:` and
uncomment `build:` in `docker-compose.yml` first. That build mounts cargo registry, git, and
target caches, so the first run is still a full release build of several minutes and later runs
reuse those mounts.

To use the prebuilt gateway too, comment out its `build:` block in
[`docker-compose.yml`](docker-compose.yml) and uncomment its `image:` and `pull_policy:` lines.
The [`pull_policy: always`](https://docs.docker.com/reference/compose-file/services/#pull_policy)
setting checks for a newer rolling image each time. From `gateways/kafka`, start both images
without compiling:

```bash
docker compose up --no-build
```

Before testing local gateway changes or running [manual testing](docs/MANUAL_TESTING.md)
Category I, restore the `build:` block and comment out `image:` and `pull_policy:`.

This starts `iggy-server` (the real Iggy broker) and `iggy-gateway-kafka` (bridge enabled,
pointed at that server) on a shared Docker network, with the gateway waiting for the server's
health check before it starts. From another terminal:

```bash
# Broker discovery works with just kcat - it has no create-topic mode of its own, though.
kcat -b 127.0.0.1:9093 -L
```

A full create-topic-then-produce flow needs a client that can send `CreateTopics`, unless
`IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED=true` (see [Auto topic creation](#auto-topic-creation)). With Python's `kafka-python` (illustrative - not exercised by an
automated test, so adjust if the library's API has moved since this was written):

```python
from kafka.admin import KafkaAdminClient, NewTopic
from kafka import KafkaProducer

admin = KafkaAdminClient(bootstrap_servers="127.0.0.1:9093")
admin.create_topics([NewTopic(name="orders", num_partitions=1, replication_factor=1)])

producer = KafkaProducer(bootstrap_servers="127.0.0.1:9093")
producer.send("orders", b"hello from kafka-python").get(timeout=5)
```

Read the record back with a real Kafka consumer - Fetch is wired to Iggy with the bridge on (see
the stub warning above), so `kcat` reads it the same way it would against a real broker:

```bash
kcat -b 127.0.0.1:9093 -C -t orders -o beginning -e
```

`-e` exits once `kcat` catches up rather than waiting for more. No consumer group needed for a
one-shot read; see [docs/CONSUMER_GROUPS.md](docs/CONSUMER_GROUPS.md) for group-based consuming.
Polling Iggy directly still works too, if you want to see the record from the other side:

```bash
docker compose exec iggy-server /usr/local/bin/iggy --username iggy \
  --password iggy-gateway-quickstart message poll kafka orders 0 --offset 0 --message-count 1
```

**Ports**: gateway `9093` (Kafka wire, the one a client dials) and `9096` (`/metrics`, `/ready`,
`/live`), Iggy `8090` (TCP, `iggy` CLI/SDK),
`3000`/`8080`/`8092` (Iggy HTTP/QUIC/WebSocket, unused by the gateway itself but published for
direct Iggy inspection).

**Config**: the compose file sets fixed dev-only root credentials (`IGGY_ROOT_PASSWORD`) so the
gateway's `IGGY_KAFKA_IGGY_PASSWORD` is known ahead of time - never reuse them outside a local
stack. See `gateways/kafka/docker-compose.yml` and the environment variable tables below for
every other knob.

**Limitations** (see the stub warning above for the full list): single gateway, single Iggy node,
SASL off by default. This is a development quick start, not a production deployment shape.

This quick start's topics use Iggy's default `Durability::Replicated` - a Produce ack is a
quorum commit, not an fsync. A `docker kill` or host power loss can lose acked records despite
the named Docker volume; the volume protects a clean `docker compose down`/`up`, not a crash.
Neither this quick start nor `phase1_e2e_tests.rs` exercises crash durability - the automated
test and the manual read-back above both only prove a produced record is readable from the
still-live process that wrote it. `docs/MANUAL_TESTING.md`'s Category I covers a *restart* (a
graceful `docker compose restart`, which flushes on the way down) as a smoke test for "does the
volume actually persist across a container restart" - it is not a crash test and does not
contradict this limitation.

**Success criteria** (tracked for [#3539](https://github.com/apache/iggy/issues/3539)): a new
contributor should reach a successful produce (and an Iggy-side read-back confirming it landed)
within 15 minutes of `git clone`, and every Phase 1 API key (CreateTopics, Metadata, Produce,
ListOffsets) has an automated test exercising the real compiled binaries end to end -
`tests/phase1_e2e_tests.rs` is that test, spawning real `iggy-server` and `iggy-gateway-kafka`
processes (not `KafkaGateway::run` in-process, as every other suite in this crate does) and
driving CreateTopics → Metadata → Produce → ListOffsets over real TCP, then reading the produced
records back through the Iggy SDK.

## Test

```bash
cargo test -p iggy-gateway-kafka
```

See [docs/TEST_SUITE.md](docs/TEST_SUITE.md) for the full suite catalog (`cargo test -p iggy-gateway-kafka -- --list` for the exact current test names - the count has drifted out of sync with the actual suites before, so it isn't pinned here).

Some `api_handler_tests`, `server_e2e_tests`, and `version_firewall_tests` cases require wire fixtures under `tools/kafka-tool/kafka_messages/` (gitignored locally; CI generates them via `scripts/ci-wire-fixtures.sh`):

```bash
./gateways/kafka/scripts/ci-wire-fixtures.sh generate
cargo test -p iggy-gateway-kafka
./gateways/kafka/scripts/ci-wire-fixtures.sh cleanup   # optional
```

Or generate only the keys the tests need:

```bash
for key in 0 1 2 10 11 12 13 14 19 22; do
  cargo run -p kafka-message-gen -- generate \
    --output gateways/kafka/tools/kafka-tool/kafka_messages \
    --api-key "$key"
done
```

## Manual testing

Before check-in, run the procedure in [docs/MANUAL_TESTING.md](docs/MANUAL_TESTING.md) (smoke, version firewall, kcat, adversarial cases).

## Scoped APIs

See [docs/SCOPE.md](docs/SCOPE.md) for [#3421](https://github.com/apache/iggy/issues/3421) deliverables, supported API key/version table, and post-foundation TODO backlog.

## Design decisions

- [docs/BRIDGE_MAPPING.md](docs/BRIDGE_MAPPING.md) — how a Kafka record becomes an Iggy message, and back
- [docs/IDEMPOTENCE.md](docs/IDEMPOTENCE.md) — InitProducerId, and how an idempotent producer writes each batch once
- [docs/OFFSET_STORAGE.md](docs/OFFSET_STORAGE.md) — where Kafka consumer group offsets live
- [docs/CONSUMER_GROUPS.md](docs/CONSUMER_GROUPS.md) — group membership, rebalances, and which gateway coordinates a group
- [docs/AUTHENTICATION.md](docs/AUTHENTICATION.md) — how a Kafka client authenticates, and why PLAIN only
- [docs/ACL_MAPPING.md](docs/ACL_MAPPING.md) — how Iggy permissions are described as Kafka ACLs
- [docs/CONFIGS.md](docs/CONFIGS.md) — topic configurations on CreateTopics, DescribeConfigs and both alter APIs, the replication factor, and the broker resource

### Delivery guarantees

With the bridge and `IGGY_KAFKA_IDEMPOTENT_PRODUCERS` on (the default), an idempotent Kafka
producer writes each batch once. The Java producer is idempotent by default. Each batch carries the producer id, the
epoch and the sequence of its first record. The Iggy partition writes a batch of one producer once.
A resend answers the offset of the first write. That holds through any gateway, and across a
gateway restart.

The switch is on by default. Builds from before the Iggy 0.10.0 release cannot read a batch that
carries a producer. These are the gateway, the Rust SDK before 0.12.0 and every client that embeds
it, and the Swift SDK. Older Iggy nodes cannot store it. Upgrade every consumer of the topics before you
run this gateway, or set `IGGY_KAFKA_IDEMPOTENT_PRODUCERS=false`. While it is off, an idempotent
producer gets at-least-once delivery. So does a producer that keeps an id from an older gateway,
until it restarts.

A producer without idempotence gets at-least-once delivery. A retry that follows a network timeout
writes the record twice. The partition keeps the last 5 batches of each producer, and at most 4096
producers. It forgets a producer that wrote nothing for a day. Past those limits a resend can
write a batch twice, as in Kafka.
[docs/IDEMPOTENCE.md](docs/IDEMPOTENCE.md) has the detail.

Transactions are **not supported**, and will not be. AddPartitionsToTxn (24), AddOffsetsToTxn
(25), EndTxn (26) and TxnOffsetCommit (28) are never advertised, so a conforming client never
sends one; `InitProducerId` with a `transactional_id` answers `UNSUPPORTED_VERSION` (35); and a
Produce request carrying a `transactional_id` gets `UNSUPPORTED_VERSION` (35) on every partition
rather than having its records stored as if they were ordinary ones. None of those closes the
connection. `docs/SCOPE.md`'s Transactions section has the ordering and the reasoning.

## Consumer groups ([#3544](https://github.com/apache/iggy/issues/3544))

A stock consumer with a `group.id` joins, takes the partitions its own assignor hands it, commits,
and resumes from its commit. With the bridge on, commits live in Iggy, so a group also resumes after
a gateway restart. `tests/kafka_client_e2e_tests.rs` checks both with the Java consumer, and a
member that leaves hands its partition to the other at its commit.

Limits:

- Group membership is gateway memory. With the coordinator log, the gateway also stores each
  completed generation in Iggy, so another gateway or a restarted one takes the group over with
  its members ([docs/CONSUMER_GROUPS.md](docs/CONSUMER_GROUPS.md#more-than-one-gateway)).
- Classic protocol only. A consumer with `group.protocol=consumer` (KIP-848) fails.
- The gateway caps the number of groups and members, and the bytes of each member. A large Kafka
  Streams application can need a higher member cap. See [Limits](#limits-4530).
- With the coordinator log, the offsets of a group without members expire 7 days after its last
  commit or after its last member left, whichever is later, in Iggy and in the log
  (`IGGY_KAFKA_OFFSETS_RETENTION_MINUTES`). Without the log, they never expire. `kafka-consumer-groups.sh --delete` and `--delete-offsets` delete them at any time
  ([docs/CONSUMER_GROUPS.md](docs/CONSUMER_GROUPS.md#deleting-groups-and-offsets)).
- If `--delete` fails with `GroupAuthorizationException` although the principal holds a global
  `manage_topics` or `manage_streams`, look in the gateway log for `the bridge user may not list
  the Iggy groups of these Kafka topics, so DeleteGroups deletes nothing`. The bridge's Iggy user,
  not the principal, lacks the permission to read the topics that the line names. `--list` still
  shows the group as `Empty`. Iggy's change log shows the groups of every topic, and a scan leaves
  those topics out rather than failing.
- Delivery is at-least-once. A consumer that stops before it commits reads those records again.

`--list` and `--describe` report a group that holds offsets in Iggy and has no members here as
`Empty`. The gateway learns these groups from Iggy's metadata change log. A group that another
gateway commits for shows within about a second. The change log needs root or the global
`manage_servers` permission on the bridge's Iggy user (`IGGY_KAFKA_IGGY_USERNAME`). Without it, the
gateway logs this warning once:

```text
the bridge's Iggy user lacks the manage_servers permission, so the gateway cannot read Iggy's
metadata change log
```

It then finds the groups with a scan that costs one Iggy call per Kafka topic. The groups of a scan
answer for 10 s, and a group that another gateway commits for shows with the next scan. Grant
`manage_servers` to the bridge user to avoid the scans
([docs/CONSUMER_GROUPS.md](docs/CONSUMER_GROUPS.md#groups-that-only-hold-offsets)).

## Several gateways ([#4515](https://github.com/apache/iggy/issues/4515))

Run one gateway beside each Iggy node, and list every gateway in the clients'
`bootstrap.servers`. Give each gateway the same `IGGY_KAFKA_BROKERS` and its own
`IGGY_KAFKA_NODE_ID`, and point its `IGGY_KAFKA_IGGY_ADDR` at the node beside it:

```bash
# The gateway beside Iggy node 1.
IGGY_KAFKA_NODE_ID=1 \
IGGY_KAFKA_BROKERS=0@gateway-0:9093,1@gateway-1:9093,2@gateway-2:9093 \
IGGY_KAFKA_IGGY_ADDR=127.0.0.1:8090 \
IGGY_KAFKA_IGGY_PASSWORD=<root password> \
cargo run -p iggy-gateway-kafka
```

- The coordinator log decides which gateway coordinates each group. Each group belongs to one of
  16 log partitions, by a hash of its id. An Iggy consumer group spreads the 16 partitions over
  the gateways. The gateway that Iggy gives a partition claims it in the log, and coordinates its
  groups. It stores each completed generation, each offset commit with its metadata, and each
  deletion there. [docs/CONSUMER_GROUPS.md](docs/CONSUMER_GROUPS.md#more-than-one-gateway)
  describes the log.
- When a gateway stops, Iggy gives its partitions to the others, and they take its groups over
  with their members and offsets. A member that keeps its heartbeat goes on without a rebalance.
  A stop on SIGTERM hands the partitions over without waiting for the session timeout. After a
  crash, the takeover waits for the Iggy session timeout, 1.2 times `heartbeat.interval`, 36 s by
  default. Iggy ends the session up to one `consumer_group.heartbeat_interval` (5 s by default)
  before or after the timeout, and the successor needs up to 4 s more.
  `tests/cluster_failover_tests.rs` checks that the takeover comes 31 to 45 s after the crash.
- Metadata lists each gateway that owns a log partition, and this gateway. It names this gateway
  as the leader of every partition. Any gateway can serve any partition, because the Iggy SDK
  sends each partition request to its primary. A client of a stopped or crashed gateway goes on
  through another at its next Metadata.
- A Java client from Kafka 4.4 names the cluster and the node that it wants to reach in
  ApiVersions (KIP-1242). A franz-go client from 1.22.0 does the same. A gateway with another node
  id or another cluster id answers `REBOOTSTRAP_REQUIRED` (129), and the client starts again from
  its bootstrap servers. So each address in `IGGY_KAFKA_BROKERS` must reach the gateway with that
  node id, and not a load balancer in front of several gateways.
- Bridged gateways share one cluster id. Gateways without the bridge each draw their own, so with
  several of them listed, a gateway compares only the node. A Java client set to
  `metadata.cluster.check.enable=false` names neither the cluster nor the node, and gets no check.
- The owner of log partition 0 is the controller. Only the controller creates and deletes topics
  and adds partitions. The others answer `NOT_CONTROLLER` (41), and Kafka admin clients retry at
  the controller. When a gateway knows no controller, it also answers 41, and its Metadata and
  DescribeCluster name controller -1. Kafka admin clients then wait and ask again. This is so while
  no gateway owns partition 0, for example when the only gateway that runs starts again after a
  crash. When the controller is gone and no gateway can load partition 0, another gateway becomes
  the controller within 25 minutes. It is the one with the lowest node id that owns another
  partition. A gateway that lists no other gateway is always the controller.
- A new controller answers `NOT_CONTROLLER` (41) to CreatePartitions for its first 25 seconds, so
  that it does not add partitions a second time beside the controller before it. This is so after
  each restart of the controller, and also when the gateways first start. The Java admin client
  retries for 60 seconds by default. A client that gives up sooner needs a second call.
- The bridge's Iggy user creates the topics `coordinators` and `coordinator_owners` and the Iggy
  consumer group `kafka-gateways` in the stream `<default stream>.meta`, where the cluster id
  lives. It needs `manage_topics` there, or an operator creates the topics first and grants it
  `read_topics`, `poll_messages` and `send_messages`. `read_topics` also covers the group.
- An operator's `coordinators` topic needs 16 partitions, durability `persisted`, an expiry of
  25 hours or more, or none, and an unlimited max size. The gateway does not start with any
  other.
- The log needs `manage_servers` on the bridge's Iggy user, to learn from Iggy's change log which
  topics Iggy deletes. Without it, a gateway with the log on by default runs without the log and
  logs a warning. With `IGGY_KAFKA_COORDINATOR_LOG=true` it does not start: a topic created again
  would start at the deleted topic's offsets. Give every gateway's bridge user the same
  permissions, since gateways with and without the log name different coordinators.
- With `IGGY_KAFKA_COORDINATOR_LOG=false`, the gateway with the lowest node id coordinates every
  group, and while it is down the groups wait for it. The others answer every group and offset
  request with `NOT_COORDINATOR` (16).
- Gateways with and without the log name different coordinators for a group. To upgrade from a
  build without the log, set `IGGY_KAFKA_COORDINATOR_LOG=false` until every gateway runs this
  build, then turn it on with every gateway stopped. Turned on one gateway at a time, a group
  can have two coordinators until the last restart, and its records can be read twice.
- An older build does not serve a log partition that a newer build wrote. Its groups wait for a
  gateway of the newer build. If that is partition 0, topic changes wait up to 25 minutes for
  another controller.
- To add a gateway, restart the others with an `IGGY_KAFKA_BROKERS` that lists it, then start
  it. A gateway that owns log partitions but is missing from a list leaves their groups without
  a coordinator there: `FindCoordinator` answers `COORDINATOR_NOT_AVAILABLE` (15), and the
  gateway log names it. If it owns partition 0, there is no controller there either.
- To lower the takeover time after a crash, lower Iggy's `heartbeat.interval`. It must stay above
  (3 times `consumer_group.heartbeat_interval` + 6.2 s) / 1.2. With
  `consumer_group.heartbeat_interval = "1s"`, that is about 7.7 s. An 8 s `heartbeat.interval`
  gives a session timeout of 9.6 s, and `tests/cluster_failover_tests.rs` checks a takeover 8.6
  to 14.6 s after a crash. A crash that also takes the metadata primary adds a view change, up to
  10 s. See `core/server/config.toml`.
- Each gateway holds the Iggy sessions that "Concurrency ceiling" counts, up to 256 producer
  sessions and about 30 others. N gateways times their sessions must stay below Iggy's
  cluster-wide clients table, 8192 sessions. Three gateways at the default limits hold about 860.
- A new Iggy client dials `IGGY_KAFKA_IGGY_ADDR` first, then the other nodes of the roster that
  the bridge read. Beside a stopped node, new producers and SASL logins go on through the other
  nodes. The bridge itself needs that address at startup. To start while that node is down,
  point it at a load balancer in front of the cluster. A DNS name with one record per node can
  bind a client's first link to the wrong node (not tested).
- With `IGGY_KAFKA_IDEMPOTENT_PRODUCERS` on every gateway (the default), an idempotent producer
  that moves to another gateway still writes each batch once.
- With TLS to Iggy, the SDK dials each node at the address the roster advertises, so each
  node's certificate must name that address, or set `IGGY_KAFKA_IGGY_TLS_DOMAIN`.

## Client networks

After bootstrap, Kafka clients connect to the broker addresses returned by Metadata, DescribeCluster and FindCoordinator. If clients reach one listener over different networks, give them reachable broker addresses with `IGGY_KAFKA_BROKERS_BY_CLIENT_CIDR`.

For example, on gateway 1 with a configured `SASL_SSL` listener on port 9093, these settings advertise DNS names by default and private addresses to clients in `10.0.0.0/8`.

```bash
IGGY_KAFKA_NODE_ID=1
IGGY_KAFKA_ADVERTISED_LISTENERS=SASL_SSL://gateway-1.example.com:9093
IGGY_KAFKA_BROKERS=0@gateway-0.example.com:9093,1@gateway-1.example.com:9093
IGGY_KAFKA_BROKERS_BY_CLIENT_CIDR=10.0.0.0/8@0@10.0.1.10:9093,10.0.0.0/8@1@10.0.1.11:9093
```

- Separate entries with commas. Use `cidr@id@host:port` or `cidr@id@PROTOCOL://host:port`. With several listeners, every entry needs a protocol. Enclose IPv6 hosts in brackets.
- Give every gateway the same mapping. For each network and protocol you configure, list every node ID in `IGGY_KAFKA_BROKERS` exactly once. With no broker list, include only this gateway's node ID. An incomplete set fails startup. Broker IDs, partition leaders, replicas, the controller and group coordinators stay the same.
- The gateway selects endpoints once per connection from the networks configured for that listener. The longest matching prefix wins. If none matches, the client gets the listener's default endpoints. A configuration can name up to 16 distinct networks.
- The gateway matches the socket peer address. IPv4-mapped IPv6 peers match IPv4 networks. Clients behind a proxy or NAT that presents one source address receive the same endpoints.

## Listeners and TLS ([#4510](https://github.com/apache/iggy/issues/4510))

The gateway binds one listener per Kafka security protocol, named the way Kafka's own `listeners`
and `advertised.listeners` are. A client is pointed back, in Metadata and FindCoordinator, at the
listener it connected through and no other, so a client on the TLS port never learns the plaintext
one.

```bash
IGGY_KAFKA_LISTENERS=PLAINTEXT://127.0.0.1:9093,SSL://0.0.0.0:9094,SASL_SSL://0.0.0.0:9095 \
  IGGY_KAFKA_ADVERTISED_LISTENERS=SSL://kafka.example.com:9094,SASL_SSL://kafka.example.com:9095 \
  IGGY_KAFKA_TLS_CERT_FILE=/etc/iggy/kafka.pem IGGY_KAFKA_TLS_KEY_FILE=/etc/iggy/kafka.key \
  IGGY_KAFKA_IGGY_PASSWORD=<root password> \
  cargo run -p iggy-gateway-kafka
```

Each security protocol can be bound once, since the protocol is also the listener's name.

No `accept()` error stops a listener. An error of one pending connection, such as a reset, retries
at once. Any other error, such as no free file descriptor, waits 10 ms before the next accept.
The wait doubles up to 1 s while the error continues.

TLS is rustls. One certificate serves every `SSL` and `SASL_SSL` listener, and the files are
re-read every `IGGY_KAFKA_TLS_RELOAD_INTERVAL_SECS`: a rotated certificate takes effect for new
connections without a restart, a key that does not match leaves the previous material serving and
logs an error. Rotate by writing the new files elsewhere and renaming them into place: a chain
written in place can be read half written, and if what was read still parses and matches the key,
the truncated chain serves until the next interval. There is no self-signed mode; mint a
certificate (`docs/MANUAL_TESTING.md` has an `openssl` recipe) and give the Kafka client the CA.

Each gateway's TLS certificate must cover the DNS names and IP addresses clients use to reach its TLS listeners. Include the bootstrap name and any default or network-specific names advertised for that gateway. For example, if gateway 1 serves the TLS listener above, its certificate needs both `gateway-1.example.com` and the IP address `10.0.1.11`.

Client certificates are checked against the CA only. There is no CRL or OCSP revocation checking, so revoke access by deleting or deactivating the Iggy user a certificate maps to. An open connection of that user closes within about a second, once the bridge reads the change in Iggy's metadata change log. Without `manage_servers` on the bridge's Iggy user, that applies to new connections only. An open connection keeps the principal its handshake resolved and the permissions that came with it.

```bash
kcat -b kafka.example.com:9094 -X security.protocol=SSL -X ssl.ca.location=ca.pem -L
kcat -b kafka.example.com:9095 -X security.protocol=SASL_SSL -X ssl.ca.location=ca.pem \
     -X sasl.mechanisms=PLAIN -X sasl.username=alice -X sasl.password=s3cret -L
```

### Client certificates (mTLS)

`IGGY_KAFKA_TLS_CLIENT_AUTH=required` (or `requested`) makes every `SSL` listener verify client
certificates against `IGGY_KAFKA_TLS_CLIENT_CA_FILE`, and the certificate names the principal
there. Its subject, rendered the way Java does (`CN=alice,OU=eng,O=Example`), goes through
`IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES`, and the result must be the name of an active Iggy user.
The gateway looks the user up through the bridge's own session, so the bridge is required and its
Iggy user needs `read_users`. A certificate whose subject no rule maps, or that names no such user,
is closed after the handshake, with the subject or name in the gateway's log at `warn`.

A `SASL_SSL` listener never asks for a client certificate, which is Kafka's default for that
protocol: SASL names the principal there.

With `requested`, a client that presents no certificate is Kafka's `ANONYMOUS` principal, which
holds no permissions. Once any listener names principals (a SASL listener, or an `SSL` listener
with client authentication), every connection that proved no identity is `ANONYMOUS`, on a
`PLAINTEXT` listener beside it too. The gateway refuses it each request that needs a global
`manage_topics` or `manage_streams`: `CreateTopics`, `DeleteTopics`, `CreatePartitions`,
`AlterConfigs`, `IncrementalAlterConfigs`, `DeleteGroups`, `OffsetDelete` and the auto-creation a
`Metadata` request asks for. `ANONYMOUS` can use every consumer group and commit its offsets, which
a user that signed in needs a read permission for. A gateway whose listeners name nobody checks no
request. [docs/AUTHENTICATION.md](docs/AUTHENTICATION.md#permission-checks) lists the checks.

The rules are Kafka's syntax, tried in order: `RULE:pattern/replacement/[LU]` applies when the
pattern matches the whole subject, `DEFAULT` keeps the subject as is. Iggy accepts any username of
3 to 50 characters, but a raw subject is usually longer than that, and is rarely the name the
operator created, so a deployment that maps identities sets at least one rule. Patterns are a
Java-compatible subset: `\d \s \w` match ASCII only and `.` stops at Java's line terminators, as on
a broker, while `(?i)`, the `u`, `U`, `m`, `x` and `R` flags, `\p{..}`, POSIX classes, `\b`, `\v`,
possessive quantifiers and the `--` and `~~` class operations are refused at startup
([docs/AUTHENTICATION.md](docs/AUTHENTICATION.md) says why). A replacement that
names a group the pattern does not have is refused at startup. That is stricter than Kafka, which
writes such a `$N` literally: `RULE:^CN=(.*)$/$2/` maps to `$2` on a broker. The reverse case,
`/$1\$2/`, makes Kafka throw while the gateway maps `alice` to `alice$2`, which is harmless because
that Iggy user must still exist:

```bash
IGGY_KAFKA_TLS_PRINCIPAL_MAPPING_RULES='RULE:^CN=([^,]+),OU=services.*$/svc-$1/L,RULE:^CN=([^,]+).*$/$1/'
```

Acting as the mapped user on the data plane is
[#4518](https://github.com/apache/iggy/issues/4518); today the identity gates admission and
answers `DescribeAcls`, as a SASL identity does.

## Authentication ([#3549](https://github.com/apache/iggy/issues/3549))

Off by default. With a `SASL_PLAINTEXT` or `SASL_SSL` listener (or `IGGY_KAFKA_SASL_ENABLED=true`
in the single-listener form) the gateway requires SASL/PLAIN before it serves any other API on
that listener, and it verifies the credentials by logging into Iggy with them.

The username and password a Kafka client sends are an **Iggy** username and password. There is no
mapping table and no credential store in the gateway: create an Iggy user for each Kafka principal
and point the client at it. Credentials are verified against `IGGY_KAFKA_IGGY_ADDR`.

```bash
IGGY_KAFKA_SASL_ENABLED=true IGGY_KAFKA_IGGY_ADDR=127.0.0.1:8090 \
  IGGY_KAFKA_IGGY_PASSWORD=<root password> cargo run -p iggy-gateway-kafka
```

Transport security to Iggy is configured separately from the Kafka side, because the two protect
different hops. The TLS variables cover every connection the gateway makes to Iggy, the credential
check's and the bridge's alike, and are refused while neither SASL nor the bridge is on:

| Variable | Default | Description |
| --- | --- | --- |
| `IGGY_KAFKA_IGGY_TLS_ENABLED` | `false` | Encrypt the gateway's connections to Iggy (`true` or `false`, nothing else). Required if the Iggy server only accepts TLS, otherwise the bridge fails to connect and every verification fails as unreachable |
| `IGGY_KAFKA_IGGY_TLS_DOMAIN` | derived from the address | Name checked against the Iggy server certificate |
| `IGGY_KAFKA_IGGY_TLS_CA_FILE` | SDK bundled roots | PEM roots to trust. Note the SDK does not use the system trust store |
| `IGGY_KAFKA_IGGY_IPC_ENABLED` | `true` on Linux without `IGGY_KAFKA_IGGY_TLS_ENABLED=true`, `false` otherwise | Bridge clients only. Move the connection to the Iggy server on the same host to its shared memory link (`true` or `false`, nothing else). Linux only |

On the host of the Iggy server, each bridge client signs in over TCP and then moves to the shared
memory link. It stays on TCP when the server runs on another host, runs with the link off or runs
as another OS user, and when a container does not share `/dev/shm` and `/tmp/iceoryx2` with the
server. The SDK logs an info line for each connection that moves to the link or stays on TCP. To
see these lines in the gateway log, set `RUST_LOG=info,iggy::links=info`. The link does not
encrypt. With `IGGY_KAFKA_IGGY_TLS_ENABLED=true`, the bridge stays on TLS unless you also set
`IGGY_KAFKA_IGGY_IPC_ENABLED=true`. The SASL credential check always uses TCP.

Each bridge client on the link takes a pool in `/dev/shm`: 768 KiB on the side of the gateway and
960 KiB on the side of the server, at the default `ipc.chunk_size` of the server (64 KiB). The
gateway opens one client for each producer session (`IGGY_KAFKA_PRODUCE_SESSIONS`), one for each
fetch slot (`IGGY_KAFKA_FETCH_SLOTS`) and a few shared clients. With the defaults and all clients
open, the pools take about 440 MiB of `/dev/shm`. The kernel counts each pool toward the memory
limit of the process that owns it. For other chunk sizes and for the free space that a setup
needs, see [shared memory sizing](../../docs/server/shared-memory-link.mdx#memory). At start,
the gateway logs the value of `IGGY_KAFKA_IGGY_IPC_ENABLED` that it uses.

Client side, for example with `kcat`:

```bash
kcat -b 127.0.0.1:9093 -X security.protocol=SASL_PLAINTEXT -X sasl.mechanisms=PLAIN \
     -X sasl.username=alice -X sasl.password=s3cret -L
```

Four things to know before switching it on:

- **PLAIN sends the password in the clear** unless the hop is encrypted: a `SASL_SSL` listener on
  the Kafka side, `IGGY_KAFKA_IGGY_TLS_ENABLED=true` on the Iggy side. A `SASL_PLAINTEXT` listener
  is only safe on a trusted network, and the gateway says so at startup. SCRAM cannot be offered at
  all, because Iggy stores one Argon2 hash per user and SCRAM needs PBKDF2-derived keys that cannot
  come from it.
- **Enabling it breaks every existing client at once.** The two SASL keys appear in the
  `ApiVersions` advertisement only while it is on, and unauthenticated clients are refused.
- **The first connection of a user costs a login**, meaning one password hash on an Iggy shard
  thread and one replicated registration. The check then signs out, so its Iggy session ends at
  once. Without the sign out, Iggy keeps the session for 36 s, and a full session table refuses new
  logins. In a cluster, a wrong password costs a hash on two nodes: a node that is behind can refuse
  a new user or password, so the gateway asks a second node before it refuses the login. If the
  roster does not list `IGGY_KAFKA_IGGY_ADDR`, for example a load balancer, it costs a hash on two
  nodes of the roster too. A later connection with the same username and password reuses that login,
  for `IGGY_KAFKA_CREDENTIAL_CACHE_LIFETIME_SECS` at most. It does so only while the bridge reads
  Iggy's metadata change log and the log shows no change of the user. The presented password must
  match the Argon2id hash that the cache keeps, so a different password goes to Iggy. Without the
  log, every connection costs a login, and connection churn is server load.
  `IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS` bounds the checks the gateway runs at once, and a peer
  whose login was rejected is refused for a delay that doubles per rejection, from 0.5s up to 30s.
- **Produce and Fetch do not check the grants of the user.** They act as the bridge's Iggy user for
  every client, so any client that signs in reads and writes what that user can. The gateway checks
  what Iggy grants the principal before admin requests, `JoinGroup`, `SyncGroup`, `Heartbeat`,
  `LeaveGroup` and `OffsetCommit`.
  [docs/AUTHENTICATION.md](docs/AUTHENTICATION.md#permission-checks) lists them.

### ACLs

`DescribeAcls` renders the authenticated principal's Iggy permissions as Kafka ACL bindings, so
`kafka-acls.sh --list` works against the gateway. It is read only: `CreateAcls` and `DeleteAcls`
are not implemented and not advertised.

`--list` here is a snapshot of the caller's own grants, not the broker-wide dump it is against a Kafka cluster. A principal sees its own permissions and nobody else's, because the gateway holds no administrative credentials, so filtering on another `User:` returns an empty listing whatever that user holds, and root's listing is root's grants rather than a catalog of every binding. Only global permissions are rendered, as wildcard bindings.

The view starts as a snapshot taken when the connection authenticated. Once the bridge reads a permission change from the metadata change log, the new permissions apply. When it reads a user deletion, deactivation or password change, connections for that user close.

If the bridge lacks `manage_servers` or its log position expires before it reads a password change, existing connections can remain open. Restarting the gateway forces those clients to sign in again.

[docs/ACL_MAPPING.md](docs/ACL_MAPPING.md) has the mapping table and what is deliberately left out.

Full reasoning, including what was rejected and why, is in
[docs/AUTHENTICATION.md](docs/AUTHENTICATION.md).

## Iggy bridge ([#3533](https://github.com/apache/iggy/issues/3533))

`src/bridge/` is the SDK integration layer: connects to Iggy, maps Kafka topics to Iggy
streams/topics, provisions them on demand, looks up high watermarks (one or many partitions of a
topic per call) and records by time for `ListOffsets`, probes and polls partitions for Fetch, and
stores and reads group offsets for OffsetCommit and OffsetFetch.
Produce ([#3535](https://github.com/apache/iggy/issues/3535)), Fetch ([#3536](https://github.com/apache/iggy/issues/3536)), ListOffsets
([#3537](https://github.com/apache/iggy/issues/3537)), Metadata ([#3534](https://github.com/apache/iggy/issues/3534)), CreateTopics
([#3538](https://github.com/apache/iggy/issues/3538)), DescribeConfigs, AlterConfigs, IncrementalAlterConfigs,
OffsetCommit and OffsetFetch ([#3542](https://github.com/apache/iggy/issues/3542)) call it.
Topic configuration behavior is in [docs/CONFIGS.md](docs/CONFIGS.md).
Tested by `bridge`'s own unit tests, `tests/bridge_iggy_integration_tests.rs` and the
`tests/*_real_bridge_tests.rs` suites. All but the unit tests start a real `iggy-server`.

### Produce ([#3535](https://github.com/apache/iggy/issues/3535))

One partition, one Iggy send. Each partition answers for itself.

| Field | Gateway |
| ----- | ------- |
| Partition | Index as sent. Both count from 0. |
| Base offset | From the send confirmation. `-1` if none. |
| `log_start_offset` | From v5. `-1`, but `0` with the second 59 that this gateway answers for a batch within 2 minutes. While it is `-1`, a Java producer retries a 59 unchanged. A client that does not wait for its earlier batches can get the `0` too early, and then store its first batch twice. See [IDEMPOTENCE.md](docs/IDEMPOTENCE.md#behavior). |
| `acks` | `0`, `1`, `-1` write the same. Other values: 21, before any per-partition check. |
| `acks=0` | Writes, answers nothing. Any failed partition closes the connection. |
| Topics | Creates none. Missing: 3. Bad name: 17. |
| `timeout_ms` | Honored, max 20 s. The Iggy send stops by then too. Past it: 7. A send that never went out: 6. |
| Compression | gzip, snappy, lz4. zstd from v7, else 76. |
| Producer id | Picks the producer's Iggy session. See [Concurrency ceiling](#concurrency-ceiling). Goes to Iggy with the batch unless `IGGY_KAFKA_IDEMPOTENT_PRODUCERS=false`, and only an id that a gateway got from Iggy. |
| Producer epoch, sequence | Go to Iggy with the batch, unless `IGGY_KAFKA_IDEMPOTENT_PRODUCERS=false`. A resend answers the first offset. A gap: 45. An older epoch: 47. A producer that the partition does not hold, above sequence 0: 59. With `false`: not checked, so a resend can write twice. |
| Producer id with a negative epoch or sequence | 87. |
| Timestamps over about 71 min apart | Clamped into one send. `kafka.ts` keeps the real one. |
| Several batches in one partition | 87, as Kafka. |
| Bytes after the batch | 87. |
| More records than the batch declares | 87, as Kafka. |
| Same partition twice in one request | Written twice. Kafka keeps the last. |
| Repeated header name in a record | 87. |
| Produce v0-2, `acks=0` | Closes the connection. |
| Undecodable request | Closes the connection. |

| Code | When | Client |
| ---- | ---- | ------ |
| 10 | Record, send or partition too large, even alone | Java splits multi-record batches. Else fails. |
| 87 | Record the gateway cannot map. Reason in `error_message` from v8. | Fails. |
| 35 | Transactional or control batch | Fails. |
| 6 | Request budget ran out. Or the gateway has no connection to Iggy, the send did not reach Iggy by the deadline, or Iggy refused it: no primary, partition busy or recreated, client shut down. Nothing written. | Retries. |
| 7 | Deadline passed: after the send went out, also when its connection broke meanwhile. Possibly written. Or while it waited for decode memory, or behind an earlier send that still runs or is in doubt. Nothing written then. | Retries. Can duplicate. |
| 56 | Until the deadline, the batch would take the free space on the data disk of the partition primary below `node.free_space_reserve`. The partition committed nothing of the batch. A geo topic stores it in the object store first, so an origin recovery with `geo.recover_unproven` can take it back. Produce v3 gets 6 instead, because it predates 56. | Retries. |

Partition cap: `max_frame_size` decompressed bytes, `max_frame_size / 64` record slots, 3 headers
per slot. Past it: 10.

Request budget: 8 partition caps, refused partitions included. Past it: 6 for the rest, not
decoded.

Decode memory: 5 partition caps across all requests, counted in bytes. A request holds what its
largest partition may decode: its bytes or 64 per record slot, whichever is more, or a whole cap
when compressed. One holding 64 KiB or more first takes one of 4 large slots, and holds no memory
while it waits for one. So large requests hold 4 caps at most, and leave 1 to the small ones.

A request waits for its producer's turn first, and holds no slot and no memory while it does.
Past its deadline waiting for any of the three: 7. A send that outlives its request keeps its slot
and its memory until it ends, 45 s at most.

[docs/BRIDGE_MAPPING.md](docs/BRIDGE_MAPPING.md) describes what a record becomes once it is stored.

### Fetch ([#3536](https://github.com/apache/iggy/issues/3536))

Per request: one probe per topic, shared with other Fetches, then polls of each partition with
records, in request order. One uncompressed batch per partition.

| Field | Gateway |
| ----- | ------- |
| Partition, offset | As sent. Both systems count from 0. |
| Iggy replica | A poll reads the node that takes the writes of the partition. A probe reads the node that leads the metadata. In a cluster, that node learns the end of a partition that it does not store from reports, about one a second. So a probe can show an older end than a poll. |
| Offset below the oldest kept one | Reads from the oldest kept one. If none is kept, no records until the next write, because a cluster replica that lost records after a crash reads the same. Kafka answers `1` here, so `auto.offset.reset=none` gets no error. |
| Partition whose only record expired | Its end is 1, so a consumer at offset 1 gets no error. Iggy reports it as an empty partition, so the gateway reads offset 0 to tell the two apart. |
| Recreated topic | Iggy starts each partition at offset 0 again, and Fetch cannot see it. Seek consumers to 0 after you recreate a topic. Otherwise writes past a consumer's old offset make it skip the records below. |
| `high_watermark` | One past the last committed offset. |
| `last_stable_offset` | Same as `high_watermark`. No transactions. |
| `log_start_offset` | Always `-1`. |
| Sessions | None opened. `session_id` is always `0`, so every request is a full one. |
| `max_wait_ms` | Honored, max 18 s. |
| `min_bytes` | Honored, as Kafka does: the request waits until the records read reach it. New bytes are estimated from Iggy's average message size. |
| `max_bytes` | Honored, max `IGGY_KAFKA_MAX_FRAME_SIZE`. |
| `partition_max_bytes` | Honored. |
| First partition with records | At least one record, even past every byte limit (KIP-74). |
| Records per partition | At most 1000 per request, polled up to 16 at a time. |
| `isolation_level`, replica id, epochs, rack, forgotten topics | Ignored. |

| Code | When | Java consumer |
| ---- | ---- | ------------- |
| `OFFSET_OUT_OF_RANGE` (1) | Offset below 0. Or an offset still past `high_watermark` after 30 s of 6 on the same connection, counted from its first 6 there. A read there in range starts the 30 s over. A node that lags clears within them. A partition with no offset past 0 never answers 1, because Iggy reports that while it loads, fences or rebuilds one. | Resets its offset (`auto.offset.reset`). |
| `UNKNOWN_TOPIC_OR_PARTITION` (3) | Topic or partition not in Iggy, or a name Kafka refuses | Refreshes metadata, retries. |
| `NOT_LEADER_OR_FOLLOWER` (6) | Iggy unreachable, not signed in, or loading the partition. A partition that stalls (see the limits below). Iggy returns no records where it reports some, or the offset is past the end (see 1). Alone, it goes out after `max_wait_ms`. | Refreshes metadata, retries. |
| `TOPIC_AUTHORIZATION_FAILED` (29) | The bridge's Iggy user lacks permission. Fetch reads as that user, not as the client. | Fails. |
| `UNKNOWN_SERVER_ERROR` (-1) | Anything else, such as a stored message the gateway cannot map. Alone, it goes out after `max_wait_ms`. Each connection reads the partition again at most once per `max_wait_ms`. | Retries the same offset. |
| `FETCH_SESSION_ID_NOT_FOUND` (70) | Top level. The request continues a session. | Sends a full request. |

The Java consumer throws on any other partition code, so Fetch sends none.

Limits:

- 20 s per request, wait included, so a waiting Fetch fits the 25 s shutdown drain. Partitions
  not read by then answer `0` with no records.
- `IGGY_KAFKA_FETCH_SLOTS` (4) requests read and encode at once. A waiting request, the probes
  that decide empty polls, or a response on a slow socket hold no slot. So response memory grows
  with connections: `max_bytes` each, or one larger record, plus the pages that a read polls
  ahead (see below).
- A message the gateway cannot map stops the consumer at its offset. Records before it are served.
  The log shows it once per connection at `warn`.
- Each slot polls on its own Iggy client. A request that takes the slot connects that client
  first. A read polls the first page of the next 8 partitions that it reads at the same time. So
  a slow partition holds up only the polls after it among those 8, and only until its own poll
  ends.
- A poll gets 2 s. A read starts polls only in the first 2 s after it takes its slot, and waits no
  longer for them. The partitions that it did not read by then answer `0` with no records, and
  the consumer asks again. A poll that still runs then goes on, and what it shows still counts
  for its partition. So a read holds its slot for about 2 s, however many of its partitions stall.
- A partition whose poll gets no answer in its time stalls: it answers 6 to every consumer with no
  poll, so the consumers of a stopped node's partitions do not keep the slots that others need.
  One re-check at a time polls the partition's end, beside the requests: 0.5 s after the miss,
  then twice as long after each re-check with no answer, up to 8 s. The first poll that answers
  ends the stall. When a partition stalls, the log warns, and again every 30 s while the stall
  lasts. When the partition answers again, the log says so at `info`.
- A poll hands its time to the Iggy SDK too. A poll with no answer then fails inside the SDK, and
  the next poll on that client looks up where the partition is. So once the partition's node fails
  over, the next re-check finds the new one.
- A partition whose last page took more than 1 s gets twice that time for its next poll, up to
  10 s, the SDK's own limit for a poll. A page with no answer in its time gets twice that time
  too, once Iggy answers a re-check or another poll of the partition. No fast page shortens that
  time in the next 10 s. The read waits past its 2 s for such a partition. So a record that needs
  more than 2 s on a slow link still comes, also while other consumers read the partition.
- A poll asks Iggy for at most 1000 messages, and for the bytes left in the partition's budget,
  but never less than 1 MiB. A read keeps each page that it polls ahead until it reaches that
  partition, so it holds at most 8 such pages. Each holds at most the larger of that budget and
  1 MiB, or one larger record.
- Probes run on one more Iggy client of their own, so they never wait behind a Produce. A request
  waits at most 2 s for its probes, then reads with what it has.
- A request loads at most 100 new topic probes per round, the oldest first. Other topics use an
  older probe. A waiting request probes 100 topics per round, in turn.
- An empty poll waits for a probe of its topic that starts after it. A read takes one such probe
  per topic, after its last empty poll there, for at most 100 topics. The other empty polls answer
  no records.
- A partition with no room left in `max_bytes` gets no poll, unless the request still owes its
  first record.
- A probe that fails with 6 or -1 leaves the last good probe in use for up to 30 s, and the polls
  decide. That probe never proves a consumer caught up, so an offset at its end gets a poll too.
- A partition that Iggy reports as loading answers 6 for 30 s, counted for the whole gateway.
  After that, Fetch polls it and the log warns once. Counters that drift read the same way.
  `ListOffsets` answers 6 for it all along, and warns too.
- A Produce through the gateway wakes a waiting Fetch of that topic at once. That includes a
  Produce that ends during the Fetch's first read. Where record waits cover each partition that the
  Fetch waits on in that topic, a wait reads the records of the Produce and hands them over, so the
  Fetch neither probes nor polls. If those waits end with no records of the topic after the
  Produce, as when a wait fails, the Fetch probes the topic then.
- Any other write, through another gateway or by a native Iggy client, wakes a waiting Fetch as
  soon as Iggy commits it. The gateway holds waits in Iggy for the next record of the partitions
  that Fetches wait on, from the offsets that they read from: one wait for each group of those
  partitions with the same Iggy primary. A record wakes only the Fetches that wait on its
  partition. A gateway holds at most `IGGY_KAFKA_RECORD_WAITS` (128) of these record waits, on
  Iggy clients of 32 waits each. The waits that the Fetches of one connection start take at most
  32 places, a quarter of that limit, so a consumer of many topics leaves room for the others. A
  group stays until no Fetch waits on its partitions for 2 s. A topic of one partition needs one
  wait. With consumers of more topics than that limit, the topics past it see such writes at probe
  rounds, as the last item of this list describes.
- A record wait reads the records that end it, up to 1,000 records and 1 MiB. Iggy returns the
  first record whatever its size, so a wait reads more when that record alone is larger. The wait
  hands its records to the Fetches that it wakes from an offset among them. Those Fetches serve
  them with no poll of their own, but in a read slot, as a poll. A Fetch that waits for
  `min_bytes` keeps the records of one wait after the other, up to its `max_bytes`, and to the
  `partition_max_bytes` and 1,000 records of each partition. It polls for the rest. A wait names
  only the partitions where a Fetch waits for a new record, not the ones where the Fetches have
  records to read.
- Record waits count against Iggy's quota of deferred polls, which the long polls of native
  clients share: `sharding.deferred_poll_max_pending_per_session` (64) for each record-wait
  client, which holds 32, and `sharding.deferred_poll_max_pending` (1024) for each shard. If native
  long polls get `DeferredPollCapacityExceeded`, lower `IGGY_KAFKA_RECORD_WAITS`. With `0`, every
  waiting Fetch keeps to its probe rounds.
- A topic without a record wait, or whose wait fails, sees such a write at a probe round. A round
  probes up to 100 topics of the Fetch, one after another. The next round starts one probe
  interval, 100 ms, after the last one ended, and a probe that started up to 100 ms before it
  counts as new. A write that lands just after the probe of its topic waits for the rest of that
  round, the interval and the next round. So a Fetch of at most 100 topics sees the write within
  about 200 ms plus the time of two rounds. For example, with 100 topics whose probes take 5 ms
  each, a round takes about 500 ms, and the write shows within about 1.2 s. A Fetch of more topics
  probes 100 of them per round, so each further 100 topics add about 100 ms and the time of one
  more round.
- In a cluster, a probe round can miss such a write for about a second, because the node that
  answers the probe learns the end of a partition that it does not store from reports. So a Fetch
  whose wait runs out also polls the partitions that no record wait covers. It does so without a
  cluster too, because Iggy lists such a server like a cluster of one node. These polls have the
  limits of every read: `max_bytes`, which the partitions before it in the request can use up, and
  the first 2 s after the read took its slot. A partition that gets no poll answers no records, and a
  later Fetch returns the write.

### Connection config

| Variable | Default | Description |
| --- | --- | --- |
| `IGGY_KAFKA_IGGY_ADDR` | `127.0.0.1:8090` | Address of the Iggy server to bridge to. Each new Iggy client dials it first, then the other nodes of the roster that the bridge read. Beside each Iggy node, set it to that node |
| `IGGY_KAFKA_IGGY_USERNAME` | `iggy` | Iggy username |
| `IGGY_KAFKA_IGGY_PASSWORD` | none - **required** | Iggy password. No default: `iggy-server` only uses the well-known `iggy`/`iggy` root credentials when started with `--with-default-root-credentials` (dev-only). Otherwise the operator sets the root password, so a hardcoded default here could never be right and would invite running as root unnoticed |
| `IGGY_KAFKA_IGGY_STREAM` | `kafka` | Default Iggy stream for a Kafka topic with no explicit mapping override |
| `IGGY_KAFKA_TOPIC_MAP_PATH` | unset | Path to a topic-mapping TOML file (see below); omit to use only the default rule |
| `IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE` | `64MiB` | Iggy's `message_bus.max_message_size`. Set both together. Larger partitions answer 10 |
| `IGGY_KAFKA_FETCH_SLOTS` | `4` | Fetch requests that read from Iggy at once, each on an Iggy client of its own. From `1` to `256`, since each client takes an Iggy session |
| `IGGY_KAFKA_RECORD_WAITS` | `128` | Waits in Iggy for the next record of the topics that Fetches wait on, on Iggy clients of 32 waits each. They wake a Fetch as soon as a write through another gateway or by a native Iggy client commits. From `0` to `1024`. With `0`, a Fetch sees such a write at a probe round, or in a cluster at the end of its wait, if its limits allow. A topic of one partition needs one wait. They count against Iggy's quota of deferred polls, which native long polls share |
| `IGGY_KAFKA_PRODUCE_SESSIONS` | `256` | Producers that get an Iggy client of their own. The rest share one. `0`: all share one |
| `IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS` | `600` | An unused Produce client closes after this long |
| `IGGY_KAFKA_IDEMPOTENT_PRODUCERS` | `true` | Passes the producer of an idempotent batch to Iggy, so each batch lands once. Iggy clients from before the 0.10.0 release cannot poll such a batch, so upgrade every consumer of the topics first, or set `false`. See [docs/IDEMPOTENCE.md](docs/IDEMPOTENCE.md) |
| `IGGY_KAFKA_TOPIC_RETENTION_MS` | `-1` | Kafka's `log.retention.ms`: the `retention.ms` of each topic the gateway creates without one. `-1` never expires. Kafka's default is 7 days, `604800000`. While the variable is unset, the gateway warns at startup. Give every gateway the same value. See [docs/CONFIGS.md](docs/CONFIGS.md) |
| `IGGY_KAFKA_TOPIC_RETENTION_BYTES` | `-1` | Kafka's `log.retention.bytes`: the `retention.bytes` of each partition of a topic the gateway creates without one. `-1` caps nothing. Otherwise at least `1073741824`, the largest Iggy segment. Give every gateway the same value |
| `IGGY_KAFKA_CONSUMER_OFFSETS_TOPIC` | `false` | Serve the internal topic `__consumer_offsets`, read only, for Burrow and kminion's `offsetsTopic` mode (`true` or `false`). After each commit, offset deletion or group deletion, the gateway appends Kafka's own records to Iggy topic `consumer_offsets` in stream `<IGGY_KAFKA_IGGY_STREAM>.meta`. It creates the topic at startup with 1 partition, a 7-day expiry and a 4 GiB cap, past which Iggy drops the oldest records. Each gateway batches its appends into one Iggy send at a time. Needs `manage_topics` on that stream, or an operator who creates the topic and grants the bridge user `read_topics`, `poll_messages` and `send_messages` on it. Give every gateway the same value. See [`OFFSET_STORAGE.md`](docs/OFFSET_STORAGE.md#the-__consumer_offsets-topic) |
| `IGGY_KAFKA_TOPIC_DURABILITY` | `replicated` | Iggy durability of the messages and consumer offsets of each topic the gateway creates: `replicated` or `persisted`. `flush.messages=1` or `flush.ms=0` on a create makes the messages `persisted`. Give every gateway the same value |

The initial connect retries a fixed, bounded number of times (`RECONNECTION_RETRIES = 3`, not the
Iggy SDK client's own default of unlimited retries, one dial per second, forever), and the whole
attempt - retries included - is capped at `REQUEST_TIMEOUT` (15s) wall-clock, so `IggyBridge::connect`
fails in bounded time whether the address refuses the connection or silently drops it, instead of
blocking the calling task indefinitely. At startup, the gateway retries a connect that a retry can
fix (6 or 7). It waits 1 s between tries, for up to 60 s. The cluster id load after it does the same.
So a gateway that starts before its Iggy node waits for it. Every other bridge call (`ensure_stream_and_topic`,
`high_watermark(s)`, `probe`, `close`) carries the same `REQUEST_TIMEOUT` for the same
reason: the SDK reconnects internally, mid-call, on a transport error, through the same
undead-lined dial path - a bridge call made well after the initial connect can still hit this if
Iggy becomes unreachable later.

`send_records` uses the Produce deadline instead:

- One request of a producer runs at a time, on that producer's client.
- The SDK stops retrying the send 50 ms before the deadline. So it sends nothing after the request
  answered, and the client's retry is the only copy of a send that never went out.
- A send still running past its deadline keeps the producer's turn until it ends. That producer's
  requests answer 7 meanwhile. Other producers send on.
- After 45 s the gateway gives up on the send. It then closes that connection before the turn
  frees, so the send cannot land after a later one. The SDK ends its write within 30 s more,
  unless Iggy stopped reading: the producer then waits until that connection breaks.
- No other API waits behind a stuck send. Each uses another client.

### Topic mapping

Default rule, no config file needed: a Kafka topic `orders` maps to Iggy stream
`IGGY_KAFKA_IGGY_STREAM` (default `kafka`), topic `orders` - the Kafka topic name carries over
unchanged. Override specific topics with a TOML file:

```toml
default_stream = "kafka"

[topics.orders]
stream = "billing"
topic = "orders_v2"

# A Kafka topic name containing dots needs the key quoted, or TOML parses it as nested
# tables ([topics.org] containing [apache] containing [kafka]) instead of one topic named
# "org.apache.kafka.events".
[topics."org.apache.kafka.events"]
stream = "billing"
topic = "kafka_events"
```

Point `IGGY_KAFKA_TOPIC_MAP_PATH` at the file to load it; topics not listed under `[topics.*]`
still fall back to the default rule.

`default_stream` is required in a map file - it has no `#[serde(default)]`, unlike `topics` -
so an override-only file with no `default_stream` key fails to load rather than falling back to
`kafka`. When both `IGGY_KAFKA_TOPIC_MAP_PATH` and `IGGY_KAFKA_IGGY_STREAM` are set, the file's own
`default_stream` always wins and the env var is ignored entirely: a TOML file is a complete mapping
document, not an overlay on top of the env var.

### Geo topics

A geo topic keeps one log for each datacenter. The other datacenters read that log from a
read-only shadow. The operator guide tells how to use them with Kafka clients
([`GEO_TOPICS.md`](../../core/server/docs/GEO_TOPICS.md#kafka-clients)).

- `CreateTopics` with the topic configuration `iggy.topic.type=geo` creates a geo topic. A geo
  topic keeps its configuration. `CreatePartitions` adds partitions to it, and none can be
  deleted. Its name is at most 216 bytes.
- The gateway lists the shadow of the geo topic `orders` of datacenter `dc-a` as `dc-a.orders`,
  as MirrorMaker 2 names remote topics. The shadow of an override's topic goes by
  `dc-a.<override key>`. An override that targets a shadow lists it under its own key.
- A stream is a shadow only when Iggy reports its `shadow_origin`.
- A shadow is read-only. A produce, a delete or a `CreatePartitions` of it answers
  `INVALID_TOPIC_EXCEPTION` (17).
- A shadow takes its name from a local topic or an override. Other local topics stay listed.
- A write resolves a name that may name a shadow by asking Iggy first. Other requests use the
  shadows the change log shows, and answer `NOT_LEADER_OR_FOLLOWER` (6) until it was read once.
  OffsetCommit and OffsetFetch answer `COORDINATOR_LOAD_IN_PROGRESS` (14) until then.

### Provisioning and idempotency

`ensure_stream_and_topic(kafka_topic, partition_count)` creates the mapped Iggy stream and topic
if either is missing. Idempotent when repeated with the *same* `partition_count`: a no-op if both
already exist with that count, and a `NameAlreadyExists` race against a concurrent caller creating
the same stream/topic is treated as success, not an error - the goal is "it exists," not "this
call created it." A *different* `partition_count` against an already-existing topic returns
`BridgeError::PartitionCountMismatch` rather than silently keeping the old count or growing it -
two concurrent callers requesting different counts for the same topic must not both see success.

A topic that `CreateTopics` or auto-creation makes takes `retention.ms`, `retention.bytes` and
`segment.bytes` from the request, else from `IGGY_KAFKA_TOPIC_RETENTION_MS` and
`IGGY_KAFKA_TOPIC_RETENTION_BYTES`. With neither set, it has no message expiry and no size cap,
as Iggy does by default, not Kafka's 7-day default. A Kafka app that assumes the 7-day default
thus accumulates data on this bridge. To bound it, set the variable, or set `retention.ms` on the
topic ([docs/CONFIGS.md](docs/CONFIGS.md)).

Iggy does not compact (#4521). A topic created with `cleanup.policy=compact`, as Kafka Connect and
Schema Registry create theirs, keeps every record and grows without bound. The gateway logs a
warning for it. Iggy has no option for the policy, so the gateway does not store it, and a
describe does not report it. Schema Registry then stops on its second start, unless
`kafkastore.topic.skip.validation=true` is set. Apicurio Registry 3 does not start. An alter that
changes the retention of a topic that keeps every record must name `cleanup.policy` in the same
request. The replication factor of the request is the number of Iggy nodes that store each
partition, and `-1` takes the Iggy default, which is every node.

Its durability is `IGGY_KAFKA_TOPIC_DURABILITY`, by default Iggy's `Durability::Replicated`. That
is a quorum commit without an additional stable-storage barrier. The disk write itself waits for a
threshold: 1024 messages or 1 MiB of unflushed data, whichever comes first. Kafka's own defaults
take the same posture. But on a single node, both can lose an acked write to a power cut before
that threshold. With `persisted`, a write completes only once it is on disk.

The bridge also keeps the Kafka cluster id in Iggy, in topic `cluster_id` of stream
`<default stream>.meta`, created on the first start with durability `persisted`, no expiry and no
size cap. Leave that stream alone: deleting it gives the next start a new id, and a topic mapping
override that targets it is refused at startup. On the start that stores the id, the bridge's Iggy
user needs to create whichever of that stream and topic is missing, then `send_messages` and
`poll_messages` on the stream. Every later start only polls. A user without `manage_streams` can
still run the gateway once an operator creates the stream and the topic (one partition,
durability `persisted`) and grants it `poll_messages` and `send_messages` on the stream: the
bridge creates only what it finds missing. See [docs/SCOPE.md](docs/SCOPE.md#cluster-id).

### Auto topic creation

With `IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED=true`, the gateway behaves like a Kafka broker with
`auto.create.topics.enable=true`. Producers, Connect source tasks, Debezium and dead-letter
topics that rely on creation by first use then work without a `CreateTopics` call.

- A `Metadata` request that names a missing topic and allows auto-creation (always below v4, the
  request's `allow_auto_topic_creation` from v4) starts creating it with
  `IGGY_KAFKA_TOPIC_PARTITIONS` partitions and answers `UNKNOWN_TOPIC_OR_PARTITION`
  (3), as Kafka does. The client finds the topic on its next refresh.
- A `Metadata` request for all topics never creates anything, and neither does Produce or Fetch.
- An invalid topic name is answered `INVALID_TOPIC_EXCEPTION` (17). Kafka's internal topics,
  `__consumer_offsets`, `__transaction_state` and `__share_group_state`, are answered
  `UNKNOWN_TOPIC_OR_PARTITION` and never created, except `__consumer_offsets` with
  `IGGY_KAFKA_CONSUMER_OFFSETS_TOPIC=true`, which the gateway serves itself. Any other name starting with `__`, such as a
  Debezium heartbeat topic, is created like any other.
- When the connection has a principal (a SASL login, a client certificate mapped to an Iggy user,
  or `ANONYMOUS` beside either), it needs a global `manage_topics` or `manage_streams`. Only global
  grants count: `manage_topics` granted on one stream does not, even where Iggy would let the
  principal create the topic. A principal without it is answered `TOPIC_AUTHORIZATION_FAILED` (29)
  for each missing topic it names, and nothing is created; topics that exist are answered as usual.
  Kafka clients treat 29 as fatal, so a consumer whose principal may not create topics should set
  `allow.auto.create.topics=false`, which keeps its lookups of a missing topic answered
  `UNKNOWN_TOPIC_OR_PARTITION` (3). A principal whose permissions could not be read is answered 3
  and nothing is created, since 29 is fatal to Java producers, consumers and Streams while Produce
  and Fetch still work for it. An explicit `CreateTopics` also requires `manage_topics`,
  answering `TOPIC_AUTHORIZATION_FAILED` (29) when the principal lacks it.
- A topic already being created is not started twice. At most 100 creations run at once; a name
  past that is started by a later refresh. A creation Iggy refuses, for example at
  `metadata.partitions_max`, is not retried for 1 second. One Iggy refuses for the bridge user's
  permissions is not retried for a minute: Iggy refuses those only after journaling the create, so
  each attempt costs a replicated metadata write. A name waiting out either still counts toward the
  100. Its first failure is logged at `warn`, and repeats within a minute at `debug`.
- Creations run as the bridge's Iggy user, like `CreateTopics`, on an Iggy client of their own.
  Both create the topic first, and the backing Iggy stream, which the topic mapping names and the
  client never does, only when Iggy reports it missing. The bridge user needs `manage_topics` on
  that stream, or globally, to create a topic in a stream that exists, and the global
  `manage_streams` to create a missing stream. A principal with `manage_topics` but no stream
  rights still gets a new stream when the mapping names one that does not exist yet.
- Like every topic the gateway creates, an auto-created topic has no message expiry (see
  [Provisioning and idempotency](#provisioning-and-idempotency)): its messages are kept until a
  client sets `retention.ms` with `AlterConfigs`.
- Shutdown cancels the creations still running before the bridge signs out, and drops their
  client if any was running, so the sign-out does not wait behind it. An embedder that builds its
  own `GatewayState` calls `shutdown_auto_topic_creation` before closing the bridge.
- `IGGY_KAFKA_TOPIC_PARTITIONS` is Kafka's `num.partitions`, so it is not only the count of an
  auto-created topic. A `CreateTopics` with `num_partitions=-1` creates as many partitions, with
  auto-creation on or off, and the broker `DescribeConfigs` reports the count as `num.partitions`.
  A client that reads it there knows how many partitions a missing topic gets.

As in Kafka, a producer or consumer still running recreates a topic right after `DeleteTopics`
removes it, on its next `Metadata` refresh. A Java consumer with `allow.auto.create.topics=true`
creates whatever topic it subscribes to, including one whose name is a typo.

With auto-creation off, the default, nothing changes: a missing topic is answered
`UNKNOWN_TOPIC_OR_PARTITION` and a client waits until something else creates it.

### Concurrency ceiling

- Each producer sends on an `IggyClient` of its own, one request at a time, so its batches land
  in order. Different producers send at once.
- A producer is its producer id, if this gateway gave that id out lately, plus its user when SASL
  is on. Every other producer is its Kafka connection: no id, an id from before a gateway
  restart, or an id from another gateway.
- Up to `IGGY_KAFKA_PRODUCE_SESSIONS` (256) of these clients are open. A full pool closes its
  least recently used free client for a new producer, if that client sat unused for 30 s.
  Otherwise the producer shares 1 more client, one request at a time, and moves to its own at a
  later request, once there is room and none of its requests runs.
- A send is in doubt when it went out and got no answer in time. The gateway sends it again, as the
  same request, until Iggy proves how it ended. Until then, the client of the producer is not free
  and the producer does not move. So its later batches for the partition wait behind that send, and
  answer 7 past their deadline.
- Three things end that wait without a proof. Iggy can refuse the send for good, for example because
  the topic is gone. Iggy can refuse a batch of an idempotent producer because the one before it is
  missing. Or a new Iggy session replaced the one that sent it, and the SDK can no longer repeat it
  (`OperationNotRetained`). The producer then goes on, and the old send can still land. After a
  missing batch, an idempotent producer sends both again, and Iggy writes each once.
- `IGGY_KAFKA_MAX_CONNECTIONS` (1024) allows more producers than sessions, so raise the session
  limit to give each its own.
- Each client costs Iggy a connection, a slot of `metadata.clients_table_max` (8192), and a slot
  of `partition.dedup_clients_max` (4096) in each partition it writes.
- A client whose producer is a connection closes, signed out, when that connection ends. Any
  other closes after `IGGY_KAFKA_PRODUCE_SESSION_IDLE_SECS` (600) unused, checked every 30 s.
- 4 clients sign in at once, 80 a second at most. More wait, up to their request's deadline.
- `IGGY_KAFKA_PRODUCE_SESSIONS=0`: all producers share one client, one request at a time.
- Metadata, CreateTopics, DeleteTopics, CreatePartitions, DescribeConfigs, AlterConfigs and
  IncrementalAlterConfigs share 1 more client, one Iggy request at a time. Fetch polls use
  `IGGY_KAFKA_FETCH_SLOTS` (4) more, one per read slot. A `ListOffsets` request for `LATEST`, or
  with lookups by time, borrows one of those slots. The re-checks of stalled
  partitions run on the same clients, at most 32 at once on each, with no slot. Topic probes use 1
  more. Record waits use 1 more for each 32 waits in use, each opened at its first wait. With auto
  topic creation on, creations use 1 more, opened at the first one. Offset calls use 8 more: a
  commit client and a read client per offset slot. Reading Iggy's metadata change log uses 1 more,
  opened at startup. It reads the log every 250 ms. The listing of `DeleteGroups` uses 1 more,
  opened at the first one. Without `manage_servers`, the scan for the groups that hold offsets
  shares that client. The coordinator log uses 6 more, opened at startup: the lease client, a read
  client and 4 append clients.
- CreateTopics, DeleteTopics and CreatePartitions writes also take one gateway-wide lock, so a
  CreatePartitions can read a topic's count and add to it with nothing in between. A
  CreatePartitions whose write outcome is unknown keeps the lock while it re-reads the topic, for
  at most 50 s after its request arrived: the 30 s request ceiling plus 20 s from the write. Admin
  calls behind it wait up to their own deadline, then answer retriable `REQUEST_TIMED_OUT` (7).
  The Java admin client does not retry that code by itself: `kafka-topics.sh` and
  `Admin.createPartitions` report a `TimeoutException`, and the caller must retry.
- OffsetCommit and OffsetFetch cost one Iggy call per partition, spread over the offset slots. In a
  cluster, an offset commit client can also open one connection per node for stores. The first
  commit for a topic also reads the topic from Iggy.
- Order: with `IGGY_KAFKA_IDEMPOTENT_PRODUCERS` on (the default), an idempotent producer keeps its
  order. The partition refuses a batch that does not follow with 45, and the producer sends it
  again. With the switch off, every producer, the idempotent Java default too, needs
  `max.in.flight.requests.per.connection=1` or `retries=0`. Otherwise a retried batch can land
  after later ones.
- Order after a 7: the send can still run. A producer with a producer id waits behind it on any
  connection. A producer that is its connection does not once it reconnects, so its retry or its
  next batch can land first. To keep that order use an idempotent producer, the Java default, or
  `IGGY_KAFKA_PRODUCE_SESSIONS=0`.

Fetches share topic probes: one `get_topic` per topic at a time, for all consumers together, on
the probe client. A caught-up consumer of a busy topic can start one per Fetch. A waiting Fetch
costs about 10 `get_topic` calls per second per topic. `ListOffsets` probes on that client too.
Each batch that a record wait sees costs one new wait and no probe or poll: the wait gives the
end of the partition and its records to the Fetches that it wakes.

### Error mapping

`BridgeError::to_kafka_error_code()` maps Iggy failures to Kafka wire error codes:

- Stream, topic or partition not found → `UNKNOWN_TOPIC_OR_PARTITION` (3). This includes the
  generic `ResourceNotFound` that a partition request returns when the server cannot resolve it
- A rejected *permission* (`Unauthorized`) → `TOPIC_AUTHORIZATION_FAILED` (29) - a real,
  fixable-by-the-Kafka-operator ACL problem
- A rejected *login* (the bridge's own `IGGY_KAFKA_IGGY_USERNAME`/`_PASSWORD` are wrong) →
  `UNKNOWN_SERVER_ERROR` (-1), deliberately **not** 29 - the Kafka client can't fix a bridge-side
  credential misconfiguration, and blaming its own ACLs for one is worse than an unexplained
  fatal error
- Connection-shaped failures → `NOT_LEADER_OR_FOLLOWER` (6). A write that ends with one never went
  out. The SDK ends one that went out and got no answer as `OperationUncertain` →
  `REQUEST_TIMED_OUT` (7), because it can still land
- An Iggy commit whose outcome is genuinely unknown (`TransientNotCommitted`) →
  `REQUEST_TIMED_OUT` (7) - retriable in real Kafka too, chosen because it's what a real broker
  sends for the same shape of failure, not to make a client stop retrying
- A call behind an earlier operation whose outcome is unknown (`LaneBlocked`), or whose outcome the
  SDK no longer keeps (`OperationNotRetained`) → `REQUEST_TIMED_OUT` (7), not -1. The call itself
  was not sent, so a retry cannot write it twice.
- A bridge-side call timeout (`BridgeError::Timeout`) → `REQUEST_TIMED_OUT` (7), the same code and
  the same reasoning as `TransientNotCommitted` above - the SDK's write/read run on a task this
  timeout cannot abort, so the outcome is unknown, not known-safe-to-retry (see Connection config's
  timeout caveat above)
- An invalid Kafka-side topic name (empty, whitespace-padded, oversized, illegal characters) →
  `INVALID_TOPIC_EXCEPTION` (17), checked before any Iggy call is made
- `PartitionCountMismatch` → `TOPIC_ALREADY_EXISTS` (36, not `INVALID_PARTITIONS` - that code's
  own text is "below 1", a different condition)
- Too many partitions requested (`TooManyPartitions`) → `INVALID_PARTITIONS` (37), reachable
  through `ensure_topic`'s `partition_count` argument once it exceeds the server's cap
- A create past the node's partition cap (`PartitionsLimitReached`, 2022) → `POLICY_VIOLATION`
  (44). See `metadata.partitions_max` below
- A send refused below the free-space reserve of the partition primary
  (`FreeSpaceReserveReached`, 4109) → `KAFKA_STORAGE_ERROR` (56), which Kafka clients retry.
  The partition committed nothing of the batch, but a geo topic stored it in the object store
  first. The SDK already retried it until its deadline. Produce v3 predates 56 and
  gets `NOT_LEADER_OR_FOLLOWER` (6), as a Kafka broker answers it. See `node.free_space_reserve`
  below
- Anything else → `UNKNOWN_SERVER_ERROR` (-1)

Fetch folds these into the codes a consumer handles: 7 → 6, 17 → 3, and any other code → -1.
OffsetCommit and OffsetFetch fold 6, 7, `RequestTooOld` and `HistoryUnavailable` into
`COORDINATOR_LOAD_IN_PROGRESS` (14), which the Java client retries in both
(`to_offset_error_code`). ListOffsets answers `HistoryUnavailable`, `LifecycleBusy` and
`ClientShutdown` with 6 and `RequestTooOld` with 7 instead of -1, because the Java `AdminClient`
fails a partition on any non-retriable code (`to_list_offsets_error_code`). `HistoryUnavailable`
refuses a read routed to an older incarnation of the partition, as after a delete and recreate; the
retry probes again and answers 3 if the topic is gone. ListOffsets reads do not get
`RequestTooOld` today, so that arm is defensive.

Produce also answers `HistoryUnavailable`, `LifecycleBusy` and `ClientShutdown` with 6 instead of
-1 (`to_produce_error_code`). The SDK returns them only for a send that wrote nothing. A send that
possibly landed ends as `OperationUncertain`, which answers 7.

### Server limits the gateway inherits

These are Iggy server limits, not gateway settings. A Kafka client cannot act on any of them, so
an operator has to.

| Limit | Default | Where |
| ------- | --------- | ------- |
| Consumer offset keys per partition, per consumer kind | 4096, ceiling 262144 | `partition.consumer_offsets_max` |
| Geo position table entries per partition, per holder kind | 4096 | fixed, `POSITIONS_PER_KIND_MAX` (geo and shadow topics) |
| Partitions of one node, all streams and topics | 0, no cap | `metadata.partitions_max` |
| Free space each node keeps on its data disk | 1 GiB | `node.free_space_reserve` |
| One user header name, and one header value | 255 bytes | fixed, `user_headers.rs` |
| All user headers of one message | 100 KB | fixed, `MAX_USER_HEADERS_SIZE` |
| Message payload | 64 MB | fixed, `MAX_PAYLOAD_SIZE` |

Only the first and third limits are configurable. A Kafka consumer group commits one offset key
per partition it holds, so `partition.consumer_offsets_max` bounds local offset keys on ordinary
topics. On geo and shadow partitions, external consumer groups also share a fixed 4,096-position
table per partition; commits that wait for bucket upload can therefore be rejected with
`TooManyConsumerOffsets` (3024) once 4,096 external group positions are occupied even if
`partition.consumer_offsets_max` is higher. `TooManyConsumerOffsets` (3024) reaches the client as
`UNKNOWN_SERVER_ERROR` because Kafka has no code for the condition. The gateway logs the real
Iggy error, so the server log is where an operator diagnoses it.

A `CreateTopics` or `CreatePartitions` that would take the node past `metadata.partitions_max`
returns `PartitionsLimitReached` (2022), which reaches the client as `POLICY_VIOLATION` (44). The
cap counts committed partitions only, so creates that run at the same time can go past it. A
`CreatePartitions` on a topic created with a fixed partition count (`PartitionResizeDisabled`,
2023) reaches the client as `POLICY_VIOLATION` too, `validate_only` included. Topics the gateway
creates are resizable, and geo topics can add partitions.

The other three decide when a Kafka record goes into the envelope instead of being stored
natively. See [docs/OFFSET_STORAGE.md](docs/OFFSET_STORAGE.md) and
[docs/BRIDGE_MAPPING.md](docs/BRIDGE_MAPPING.md).

## Limits ([#4530](https://github.com/apache/iggy/issues/4530))

Some gateway limits are lower than the Kafka values, so the gateway refuses some requests that
Kafka accepts. When a limit refuses a request, the gateway log names the variable that raises it.

| Limit | Gateway default | Variable | Kafka |
| --- | --- | --- | --- |
| Request frame | 8 MiB | `IGGY_KAFKA_MAX_FRAME_SIZE` | 100 MiB, `socket.request.max.bytes` |
| Array elements of one request: topics, partitions, replica ids, configuration entries and keys together | 4096 | None | No cap |
| Consumer groups | 1000 | `IGGY_KAFKA_MAX_GROUPS` | No cap |
| Members of one group | 1000 | `IGGY_KAFKA_MAX_MEMBERS_PER_GROUP`, at most 4096 | No cap by default, `group.max.size` |
| Members of all groups | 10,000 | `IGGY_KAFKA_MAX_TOTAL_MEMBERS` | No cap |
| One member: its JoinGroup, or one assignment | 64 KiB | `IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES` | No cap of its own. A classic group is one record of `__consumer_offsets`, so the whole group must fit `message.max.bytes`, about 1 MiB |
| Member list that a group leader gets | 4 MiB | `IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES` | The same record limit as above |
| Topics in one admin request | 100 | `IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST`, at most 4096 | No cap |
| Partitions of a new topic, or partitions that one CreatePartitions adds to a topic | 1000 | None. It is the Iggy cap, `TooManyPartitions` | No cap |
| Group id | 246 bytes | None. The Iggy group `kafka.cg.<group>` holds the offsets, and an Iggy name holds at most 255 bytes | 32,767 bytes, the protocol string limit |
| Messages of one partition in one Fetch | 1000 | None | Limited by bytes only, `max.partition.fetch.bytes` |

### Group caps

The group caps are admission limits. The gateway checks them as a group or a member joins, and
as a group leader sends the assignments. A member stays until its session expires, so the caps
bound the memory of the groups that the gateway holds at one time.

Each member keeps its subscription and its assignment, at most 2 x the member cap. With the
coordinator log, the gateway also keeps a copy of each stored generation, so a member takes at
most 4 x the member cap. At the defaults, 10,000 members take at most about 1.2 GiB without the
log, and about 2.4 GiB with it.

This bound is for a steady state, in which groups leave no faster than the gateway removes them
from the coordinator log. A group that empties frees its member slots at once, and new members
can take them. Its stored generation stays until the gateway writes its removal to Iggy. The
gateway writes removals every 5 seconds, and again at the next try while Iggy refuses a write.
Until then, each member of the group keeps up to 2 x the member cap. So add 2 x the member cap
for each member of a group that left and is not removed yet.

A gateway that takes over groups from another gateway restores them with all their members. It
does not check its caps then, so its groups can go past the caps and past this bound. Size
`IGGY_KAFKA_MAX_GROUPS` and `IGGY_KAFKA_MAX_TOTAL_MEMBERS` for all the groups that one gateway
can take over. Past these caps, a new group or member gets `COORDINATOR_NOT_AVAILABLE` (15), and
the client tries again until enough groups leave.

Give every gateway the same caps, and raise a cap on every gateway before clients rely on it. A
gateway with lower caps can take over a group that is over them. Past
`IGGY_KAFKA_MAX_MEMBERS_PER_GROUP`, the members of the group can rejoin, but a new member gets
`GROUP_MAX_SIZE_REACHED` (81) until the group is below the cap. The byte caps also stop a member
that rejoins. A JoinGroup or an assignment over the member cap gets `INVALID_REQUEST` (42). A
JoinGroup that leaves the member list over the roster cap gets `GROUP_MAX_SIZE_REACHED` (81). The
Java client stops on both, so the next rebalance of the group can fail. If a restored group is
over the caps, the gateway warns.

The member cap counts the metadata of every protocol in one JoinGroup, with the protocol names,
the protocol type and the instance id. A Java consumer sends its subscription once for each
assignor in `partition.assignment.strategy`. With the two default assignors, a subscription can
hold about half the cap. A Kafka Streams application sends one protocol.

When you raise the member cap, also check these limits:

- A request must fit `IGGY_KAFKA_MAX_FRAME_SIZE`. The SyncGroup request of a group leader holds
  the assignments of all members.
- A group has at most 4096 members. The SyncGroup request of the leader holds one assignment
  for each member, and one request holds at most 4096 array elements.
- With the coordinator log, the state of a group is one Iggy message. Its payload must fit
  `IGGY_KAFKA_IGGY_MAX_MESSAGE_SIZE` less 4 KiB for the send frame and 64 bytes for the message
  header. Iggy also limits a payload to 64,000,000 bytes. So at the default 64 MiB, a group
  holds at most 64,000,000 bytes, about 61 MiB, and a larger message size does not raise it. A
  larger generation gets `UNKNOWN_SERVER_ERROR` (-1), the group rebalances, and the gateway warns.
- The member list must fit `IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES`.

### Admin requests

`IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST` counts the topics of one request this way:

| API | What the cap counts | Array elements of the request |
| --- | --- | --- |
| CreateTopics | Each topic name once. A repeated name gets `INVALID_REQUEST` (42) | Topics, manual assignments, replica ids and configuration entries |
| CreatePartitions | Each topic name once. A repeated name gets `INVALID_REQUEST` (42) | Topics, manual assignments and broker ids |
| DeleteTopics | Each name, repeats included | Names |
| DescribeConfigs | Each topic name once, and each broker resource | Resources and configuration keys |
| AlterConfigs and IncrementalAlterConfigs | Each topic name once | Resources and configuration entries |

A request over the cap gets `POLICY_VIOLATION` (44) for each resource and changes nothing. A
repeated name in CreatePartitions keeps its `INVALID_REQUEST` (42).

One request holds at most 4096 array elements, and no variable raises this. The gateway counts
them before it reads the request, so a request with nested entries reaches fewer topics than the
cap. For example, an AlterConfigs request with one entry for each topic reaches 2048 topics. The
gateway warns about a request with more elements and does not read it. CreateTopics,
DescribeConfigs, AlterConfigs and IncrementalAlterConfigs answer with one `INVALID_REQUEST` (42)
result for a resource with an empty name. CreatePartitions and DeleteTopics answer with an empty
result list, because their responses have no error code outside the results.

A DescribeConfigs response holds at most `IGGY_KAFKA_MAX_FRAME_SIZE` bytes. With documentation
and synonyms, the answer for one topic takes about 6 KB. The gateway answers the resources in
request order while the response fits. The other resources get `POLICY_VIOLATION`
(44), and the gateway warns.

Fetch costs more bandwidth and CPU than Kafka does, but it returns the same records. It sends
one uncompressed batch per partition, where Kafka sends the batches as they are stored. It opens
no fetch sessions (KIP-227), so each Fetch request names all of its partitions again.

## Wire fixture tool

See [tools/kafka-tool/README.md](tools/kafka-tool/README.md).
