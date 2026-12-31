# Cross-SDK conformance suite

This directory holds one corpus of YAML test files that every Iggy SDK runs.
A single Rust program, `iggy-conformance`, loads the files, sends each call to an SDK agent and judges every answer.
An SDK agent is a small program that turns JSON commands into SDK calls.
The agent never decides whether a test passes, so no SDK can run a weaker version of a test.

The suite follows the MongoDB unified test format, with one change.
MongoDB gives each driver its own runner. Here one orchestrator owns the parser, the matcher and the result forms.

## Run the suite

Start a new server, then run the corpus with the built-in Rust agent:

```bash
cargo build --bin iggy-server --bin iggy --bin iggy-conformance
IGGY_ROOT_USERNAME=iggy IGGY_ROOT_PASSWORD=iggy \
  IGGY_ENCRYPTION_ENABLED=true IGGY_ENCRYPTION_KEY=/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE= \
  IGGY_METADATA_CHANGE_LOG_RESOURCE_CAPACITY=64 target/debug/iggy-server
target/debug/iggy-conformance run --server 127.0.0.1:8090 --disposable
```

The corpus needs these server settings:

| Setting | Tests |
| --- | --- |
| `IGGY_ENCRYPTION_ENABLED=true` and an `IGGY_ENCRYPTION_KEY` | `streams/stream_options.yaml`, keyed streams in `metadata/metadata_changes.yaml` |
| `IGGY_METADATA_CHANGE_LOG_RESOURCE_CAPACITY=64` | the expired cursor in `metadata/metadata_changes.yaml` |

Without them those tests fail, so a run with a wrong server stays red.

`--disposable` says that the server is new and belongs to the run. The orchestrator then refuses a server that holds a
stream or a user other than root, and it deletes every stream and every user except root before each test. Without
`--disposable`, the orchestrator deletes only the streams and users that the run created, after each test. A create
with an unknown outcome, such as one with a lost reply, can leave its stream or user behind, and the JSON report names
it under `leftovers`. On a shared server, a test can also fail on a name that another client uses.

To run another SDK, build its agent and give the command that starts it. For the Go agent:

```bash
(cd conformance/agents/go && go build -o iggy-agent .)
target/debug/iggy-conformance run --server 127.0.0.1:8090 --disposable --skips conformance/skips.toml \
  --agent conformance/agents/go/iggy-agent
```

`scripts/run-conformance-tests.sh <sdk>` does all of this the way CI does. It starts a single node, a node that
cannot reach quorum and a two-node cluster on fixed local ports, each with a new data directory and a random root
password, so no other client can sign in. The leader of the cluster is in rack `zone-leader` and the follower in
`zone-follower`. It builds the agent, runs the corpus with `--disposable` and the skip list,
and writes the reports and the server logs to `reports/`. Its header lists the environment variables. Two runs on one
machine need two loopback addresses in `CONFORMANCE_HOST`. The cluster proxy host, `127.0.1.1` by default, needs
Linux or a loopback alias on macOS.

The script builds and runs the agents of `rust`, `go`, `python`, `csharp`, `java`, `swift`, `node`, `cpp` and `php`.
Each agent other than the Rust one lives in `conformance/agents/<sdk>/` with its own build files, and its case in the
script builds it. On a machine without Swift or the PHP headers, the agent of that SDK builds and runs in Docker. With
`CONFORMANCE_AGENT` set, the script runs any other agent command.

Other options:

| Option | Effect |
| --- | --- |
| `--tests <directory>` | The corpus. Default `conformance/tests`. Test ids are relative to it. |
| `--server <address>` | The single node. Default `127.0.0.1:8090`. |
| `--username`, `--password` | The root credentials of every server. Default `iggy`. |
| `--transport <name>` | `tcp` (the default), `http`, `quic` or `websocket`. |
| `--no-quorum <address>` | The address of a cluster node that cannot reach quorum. Tests with `topology: no_quorum` need it. |
| `--leader <address>`, `--follower <address>` | The addresses of the two nodes of a cluster. Tests with `topology: cluster` need them. The run waits until `--leader` leads, and fails if another node does. |
| `--cluster-proxy-host <host>` | The host that the cluster nodes advertise to clients from that host. The orchestrator listens there on the port of each node and dials the nodes from it. Tests that name `@leader` or `@follower` need it. |
| `--disposable` | The servers are new and belong to this run, so the orchestrator cleans each one fully before each test. |
| `--filter <text>` | Runs only the tests whose id contains the text. |
| `--junit <file>`, `--json <file>` | Writes the results as JUnit XML or as a JSON report, again after each test. |
| `--skips conformance/skips.toml` | Fails the run on a skip or a divergence that the list does not allow. |
| `--call-timeout <time>` | The longest wait for an answer without a time bound. Default `90s`. |
| `--hello-timeout <time>` | The longest wait for the hello, which covers the start of the agent. Default `300s`. |

A run fails on a failure that no divergence names, on an error, on a broken rule of the skip list, and when no test
passed or failed.

The other commands are:

- `iggy-conformance check` loads every file and reports the first mistake, without a server.
- `iggy-conformance record --filter <text>` runs tests with the Rust agent and prints every answer as a JSON line.
  It passes past mismatches, so it writes no reports and takes no skip list.
- `iggy-conformance matrix a.json b.json` joins the JSON reports of several SDKs into one Markdown table.
- `iggy-conformance agent` is the Rust agent. If `--agent` is `rust`, the orchestrator starts it.

## Layout

```text
conformance/
  tests/<area>/*.yaml   the corpus
  skips.toml            the skips that each SDK may have, each with an issue
  agents/<sdk>/         the agents of the SDKs other than Rust
core/conformance/       the orchestrator and the Rust agent
```

## Test file format

A test file is YAML. Its keys are fixed, and an unknown key fails the load.

| Key | Meaning |
| --- | --- |
| `schema_version` | The format version, `"1.0"`. The runner refuses any other version, because the corpus and the orchestrator come from one commit. |
| `description` | What the file tests. |
| `run_on` | Optional. A list of requirement sets. If one set matches, the file runs. |
| `initial_data` | Optional. Calls that the orchestrator makes with its own client before each test. Then it polls each new partition until a poll succeeds, because the teardown of a deleted partition runs after the delete commits. |
| `tests` | The tests. |

Each test has these keys:

| Key | Meaning |
| --- | --- |
| `description` | A sentence that is unique in the file. The test id is `<file path>#<description>`. |
| `run_on` | Optional. Requirement sets, as at the file level. |
| `create_entities` | The clients that the agent creates before the first operation. |
| `operations` | The calls, in order. The first failed call ends the test. |
| `expect_frames` | Optional. The frames that the fault proxy recorded for a client. See [Fault proxy](#fault-proxy). |
| `outcome` | Optional. Calls that the orchestrator makes with its own client after the operations, `expect_frames` and the reset of the agent, each with `expect_result`. Use it for the final state, such as messages stored once. |

`check` also decodes the arguments of every call, and checks that each `$$ref` names an earlier capture, that each
`await` names a running task, and that a test that uses the proxy runs on `tcp` only. A test that names `@leader` or
`@follower` needs `topology: cluster`.

### Requirements

A requirement set has these fields. A field that a set does not name always matches.

| Field | Meaning |
| --- | --- |
| `topology` | `single`, `no_quorum` or `cluster`. The run must have that deployment. |
| `transports` | The transports on which the test can run, such as `[tcp]`. |
| `capabilities` | The agent capabilities that the test needs, such as `[reader]`. |
| `disposable` | `true` for a test that counts what the whole server holds. The run must have `--disposable`. |

When no set matches, the test is a skip and the report gives the reason.

### Entities

```yaml
create_entities:
  - client: {id: client0}
  - client: {id: client1, node: no_quorum, login: none}
```

| Client field | Meaning |
| --- | --- |
| `id` | The name that operations use. `orchestrator`, `proxy` and `admin` are reserved. |
| `login` | `root` (the default), `none`, or `{username, password}`. |
| `node` | `default` (the single node), `no_quorum`, `leader` or `follower`. |
| `through_proxy` | `true` connects the client through a fault proxy of its own. `check` refuses it with a `node` other than `default`, because a cluster client moves to the addresses that the nodes advertise. |
| `rack` | The rack of the client. The orchestrator passes it in the `rack` argument of `create`. It needs the `client_rack` capability. |

A call such as `build_reader` creates an entity of another kind. Its `save_result_as` names the new entity.

### Operations

```yaml
- object: client0
  name: get_stream
  arguments: {stream_id: {$$ref: stream_id}}
  expect_result: {name: orders}
```

| Key | Meaning |
| --- | --- |
| `object` | An entity id, `orchestrator`, `proxy` or `admin`. |
| `name` | The method. For an entity, it is the Rust SDK method name. |
| `arguments` | The arguments, named after the Rust parameters. |
| `expect_result` | The expected result. Without it, the call must still succeed. |
| `expect_error` | The expected error: `{name: unauthenticated}` or `{code: 40}`, and optionally `operation_id` and `partition_id`. |
| `save_result_as` | The id of the entity that the call creates. |
| `background` | Starts the call as a task with this name. An `await` collects its answer later. |
| `within`, `not_before` | Time bounds such as `2s` or `200ms`. For an `await`, they count from the start of the task. |
| `eventually` | Repeats a call every 100 milliseconds until the answer matches, for at most this time. It needs an expectation, and it takes no time bounds and no saved entity. The call must change nothing in the server or the SDK. An example is `get_metadata_changes`. `check` refuses it on a write, on a poll that stores an offset and on `next` of a reader or a consumer, because each `next` takes a batch. |

An operation on `admin` calls a method with the orchestrator's own client, which is the Rust SDK. Use it for a setup
step that the test does not check, so that a divergence of the SDK under test fails only the tests that check that
call.

An error name is the snake_case name of the `IggyError` variant, as in the shared codec fixtures.
The orchestrator maps the name to its code.

The `orchestrator` object has these calls:

| Call | Arguments | Effect |
| --- | --- | --- |
| `wait` | `duration_ms` | Sleeps. |
| `await` | `task` | Collects the answer of a task and matches it with `expect_result` or `expect_error`. |
| `cancel` | `task` | Cancels a task, as an application drops a call that it no longer wants. |
| `close` | `entity` | Closes an entity. |

### Fault proxy

A client with `through_proxy: true` connects through a proxy listener of its own, so every frame on the listener
belongs to that client. The proxy reads the 256-byte consensus header of each frame, and the result section of a reply
that has one. It records the frame and forwards the bytes unchanged, so checksums stay valid. A reply takes its command
and its session from the request with the same request number on its connection. A deferred-poll cancel reuses the
request number of its poll and gets no reply, so it does not replace the poll. The proxy covers plain TCP only, so a
test that uses it declares `transports: [tcp]`.

The `proxy` object has these calls:

| Call | Arguments | Effect |
| --- | --- | --- |
| `fail_frames` | `client`, `match`, `action`, `skip`, `times`, `delay_ms` | Applies the action to the matching frames. |
| `refuse_connections` | `client`, `duration_ms` | Closes each new connection to the listener for the given time. |
| `clear_rules` | `client` | Removes the rules of the client. |

`match` selects frames by `direction` (`request` or `reply`), `command`, `code` and `committed`, which loses only a
reply after a commit. `drop_request` and `drop_reply` imply their direction, and a contradiction fails the load.
`skip` lets the first matching frames through, and `times` limits the frames that the rule changes. The default is
one frame.

| Action | Effect | What it models |
| --- | --- | --- |
| `drop_request` | The server never sees the request. The connection stays open. | A primary that ignores a request |
| `drop_reply` | The server applies the request, and the reply never arrives. | A reply lost after the commit |
| `close_before_forward` | The proxy closes the connection instead of forwarding. | A network failure before the server |
| `close_after_forward` | The proxy forwards the frame, then closes the connection. | A failure with an unknown outcome |
| `delay` | The proxy holds the frame for `delay_ms`. Later frames in the same direction wait behind it. | A slow network or a slow primary |

`expect_frames` matches the recorded frames of a client as a list:

```yaml
expect_frames:
  - client: client0
    commands: [consumer_group.join]
    direction: request
    frames:
      - {request: {$$capture: lost}, outcome: dropped}
      - {request: {$$ref: lost}, outcome: forwarded}
```

`commands` and `direction` select frames, and pings are left out unless `include_pings` is `true`. `frames` is a list,
or an operator on the list, such as `{$$contains: [...]}` when the number of frames depends on timing.
`client` can be a list, such as `["@leader", "@follower"]`. Its frames then match as one list in the order the proxy
read them.

In a run with `--cluster-proxy-host`, each cluster node advertises the proxy host to clients from the proxy host, with
`advertised_addresses` and `client_cidr`. The orchestrator listens there on the port of each node for the whole run and
dials the nodes from the proxy host. So every SDK client of the cluster goes through the proxy, also after a redirect,
and the admin client of the orchestrator stays direct. The clients of a test share these listeners. The proxy calls
and `expect_frames` name them `@leader` and `@follower` in place of a client. `@leader` is the metadata primary, and
the orchestrator checks it before each cluster test. A partition primary can be on either node, so a fault test on a
partition arms both listeners. Without `--cluster-proxy-host`, a test that names them skips.

At the end of each test, the orchestrator closes the proxy listeners of the test and drops the frames that `delay`
holds. It also clears the rules and the recording of each shared listener, and restarts its connection count and its
clock.

Each frame has these fields:

| Field | Meaning |
| --- | --- |
| `listener` | The client or the node, such as `@leader`, whose listener read the frame. |
| `connection` | The proxy's number of the TCP connection on its listener, from 1. |
| `direction` | `request` or `reply`. |
| `command` | The protocol command name of `iggy_binary_protocol::codes::command_name`, such as `message.send`. A frame without a request has the consensus command, such as `ping_client`. |
| `code` | The command code. A reply has the code of its request. |
| `request`, `client`, `session` | The request number, the client id as decimal text, and the session. A reply has the session of its request. |
| `status` | The status in the reply header: zero, or the code of an error before the commit. Zero alone does not prove a commit. |
| `result` | The code in the result section of a reply to a metadata or consumer-offset operation, or of a non-empty `Register` reply. A section that such a reply lacks or that does not decode gives `invalid`. |
| `committed` | For a reply, whether the header marks a committed result (`ReplyHeader::has_committed_result`). |
| `size`, `at_ms` | The frame size, and the milliseconds since the listener started. |
| `outcome` | `forwarded`, `dropped`, `delayed`, `closed_before` or `closed_after`. |

A reply succeeds only with a zero `status`. If its operation has a result section, the reply also needs a zero
`result`. An empty `Register` reply has no result section, but it is a failed sign-in.

### Matching

- Every field of an expected object must match. The actual result can have more fields.
- Lists match in order and in length.
- `1` and `1.0` are the same number.
- A one-key object whose key starts with `$$` is an operator.

| Operator | Matches |
| --- | --- |
| `{$$exists: false}` | An absent or null field. `true` needs a field that is not null. Only as the value of a field. |
| `{$$type: integer}` | A value of the type, or of one of a list of types, such as `{$$type: [string, null]}`. The types are `null`, `boolean`, `number`, `integer`, `string`, `array` and `object`. |
| `{$$any: [a, b]}` | A value that matches one of the expectations. |
| `{$$not: a}` | A value that does not match the expectation. |
| `{$$len: 3}` | A list, object or text of that length. The length can be an expectation, such as `{$$gte: 1}`. |
| `{$$gte: 1}`, `{$$lte: 9}` | A number at or above, or at or below, the bound. The bound can be a capture, such as `{$$lte: {$$ref: op}}`. |
| `{$$unordered: [a, b]}` | A list of the same length in any order. |
| `{$$contains: [a]}` | A list that has a distinct item for each expectation. |
| `{$$zip: {name: a}}` | Hex text of a ZIP archive. Each member that the operand names exists, and its content, read as text, matches the expectation. |
| `{$$capture: name}` | Any value but null. The test keeps it under the name. |
| `{$$ref: name}` | The captured value. In `arguments`, the captured value replaces the operator. A name that nothing captured is an error of the test, also under `$$not`. |

Each test starts with captures of the run: `root_username`, `root_password`, `server_address`, `transport`, and in a
run with a cluster `leader_address` and `follower_address`. A test reads them and never captures them. `transport` is
the name that a client info gives the transport of the run: `TCP`, `QUIC`, `HTTP` or `WebSocket`.

## Methods

The orchestrator checks the arguments of each call before it sends the call.
An identifier is a JSON number for an id and JSON text for a name, also text of digits such as `"7"`.

| Method | Entity | Arguments | Result |
| --- | --- | --- | --- |
| `connect`, `disconnect`, `ping`, `logout_user` | client | none | null |
| `login_user` | client | `username`, `password` | identity |
| `get_stream` | client | `stream_id` | stream details or null |
| `get_streams` | client | none | list of streams |
| `get_streams_page` | client | `order`, `descending`, `limit`, `cursor`, `name` | page of streams |
| `create_stream` | client | `name`, `encryption_key_hex` | stream details |
| `update_stream` | client | `stream_id`, `name`, `reset` | null |
| `delete_stream` | client | `stream_id` | null |
| `get_topic` | client | `stream_id`, `topic_id` | topic details or null |
| `get_topics` | client | `stream_id` | list of topics |
| `get_topics_page` | client | `stream_id`, `order`, `descending`, `limit`, `cursor`, `name` | page of topics |
| `create_topic` | client | `stream_id`, `name`, `partitions_count`, `message_expiry`, `max_topic_size` | topic details |
| `update_topic` | client | `stream_id`, `topic_id`, `name`, `message_expiry`, `max_topic_size`, `reset` | null |
| `delete_topic` | client | `stream_id`, `topic_id` | null |
| `create_partitions`, `delete_partitions` | client | `stream_id`, `topic_id`, `partitions_count` | null |
| `delete_segments` | client | `stream_id`, `topic_id`, `partition_id`, `segments_count` | null |
| `get_partitions_page` | client | `stream_id`, `topic_id`, `order`, `descending`, `limit`, `cursor` | page of partitions |
| `send_messages` | client | `stream_id`, `topic_id`, `partitioning`, `messages` | null |
| `poll_messages` | client | `stream_id`, `topic_id`, `partition_id`, `consumer`, `strategy`, `count`, `commit`, `max_wait_ms`, `min_count` | polled messages |
| `create_consumer_group` | client | `stream_id`, `topic_id`, `name` | consumer group |
| `get_consumer_group` | client | `stream_id`, `topic_id`, `group_id` | consumer group or null |
| `delete_consumer_group` | client | `stream_id`, `topic_id`, `group_id` | null |
| `get_consumer_groups` | client | `stream_id`, `topic_id` | list of consumer group summaries, in id order |
| `get_consumer_groups_page` | client | `stream_id`, `topic_id`, `order`, `descending`, `limit`, `cursor`, `name` | page of consumer group summaries |
| `join_consumer_group`, `leave_consumer_group` | client | `stream_id`, `topic_id`, `group_id` | null |
| `store_consumer_offset` | client | `consumer`, `stream_id`, `topic_id`, `partition_id`, `offset` | null |
| `get_consumer_offset` | client | `consumer`, `stream_id`, `topic_id`, `partition_id` | consumer offset or null |
| `delete_consumer_offset` | client | `consumer`, `stream_id`, `topic_id`, `partition_id` | null |
| `store_consumer_position`, `delete_consumer_position` | client | `consumer`, `stream_id`, `topic_id`, `checkpoint` | null |
| `build_reader` | client | `stream_id`, `topic_id`, `consumer`, `partitions`, `start`, `max_wait_ms`, `commit` | null, and a reader entity |
| `build_consumer` | client | `stream_id`, `topic_id`, `group`, `max_wait_ms`, `count`, `commit` | null, and a consumer entity |
| `resolve_operation` | client | `operation_id`, `deadline_ms` | null |
| `abandon_operation` | client | `operation_id` | null |
| `send_binary_request` | client | `code`, `payload_hex` | raw reply |
| `send_binary_request_to_replica` | client | `code`, `payload_hex`, `replica` | raw reply |
| `describe_options` | client | `scope` | list of option specs |
| `get_me` | client | none | client info details |
| `get_client` | client | `client_id` | client info details or null |
| `get_clients` | client | none | list of client infos |
| `get_stats` | client | none | stats |
| `snapshot` | client | `compression`, `snapshot_types` | snapshot |
| `create_user` | client | `username`, `password`, `status`, `permissions` | user details |
| `get_user` | client | `user_id` | user details or null |
| `update_user` | client | `user_id`, `username`, `status` | null |
| `delete_user` | client | `user_id` | null |
| `get_users` | client | none | list of users |
| `get_users_page` | client | `order`, `descending`, `limit`, `cursor`, `name` | page of users |
| `update_permissions` | client | `user_id`, `permissions` | null |
| `change_password` | client | `user_id`, `current_password`, `new_password` | null |
| `get_personal_access_tokens` | client | none | list of personal access tokens of the signed-in user |
| `create_personal_access_token` | client | `name`, `expiry` | raw personal access token |
| `delete_personal_access_token` | client | `name` | null |
| `login_with_personal_access_token` | client | `token` | identity |
| `get_metadata_changes` | client | `start`, `groups`, `limit` | metadata changes |
| `get_connection_info` | client | none | connection info |
| `get_cluster_metadata` | client | none | cluster metadata |
| `retire_geo_origin` | client | `origin` | null |
| `next` | reader | none | polled messages |
| `next` | consumer | none | received message |

The argument forms are:

| Argument | Forms |
| --- | --- |
| `message_expiry`, `expiry` | `never`, `server_default`, or microseconds |
| `max_topic_size` | `unlimited`, `server_default`, or bytes |
| `partitioning` | `balanced`, `{partition_id: 0}` or `{messages_key: text}` |
| `messages` | A list of `{id, payload}` or `{id, payload_hex}`, with optional `headers: [{key: {kind, value}, value: {kind, value}}]`. `id` is decimal text. |
| `consumer` | `{consumer: 1}` or `{group: readers}`. `poll_messages` and `build_reader` can leave it out, and the consumer is then `{consumer: 0}`, the default of the Rust SDK. The offset and position methods require it. |
| `strategy`, `start` | `first`, `last`, `next`, `{offset: 0}` or `{timestamp: microseconds}` |
| `checkpoint` | `{message: N}`: the checkpoint of message N, counted from 0, of the last `poll_messages` answer of the same client. An SDK builds a checkpoint only from a read, so the agent keeps the last poll result of each client until `reset`. Once the agent answers a `cancel`, the cancelled poll changes no checkpoint. |
| `commit` | `manual` (the default), `on_read`, or `after_processing`: a commit of each message once the caller takes the next one, and of the last one on close |
| `reset` | Option keys to reset to their server defaults, such as `[max_topic_size]` |
| `group` | The name of a consumer group that exists. `build_consumer` joins it and never creates it. The consumer builders of the SDKs take a group by its name. |
| `scope` | `stream`, `topic` or `user` |
| `compression` | `stored`, `deflated`, `bzip2`, `zstd`, `lzma` or `xz` |
| `order`, `descending`, `limit`, `cursor`, `name` | A page query: `order` is `id` (the default) or `created`, `descending` is false by default, `limit` is 1 to the server maximum, `cursor` is the `next` text of the page before, and `name` keeps the entries whose name holds the text. Without `limit` the agent leaves the default of its SDK. |
| `snapshot_types` | A list of `filesystem_overview`, `process_list`, `resource_usage`, `test`, `server_logs`, `server_config` or `all` |
| `status` | `active` (the default) or `inactive` |
| `permissions` | `{global: {manage_servers, read_servers, manage_users, read_users, manage_streams, read_streams, manage_topics, read_topics, poll_messages, send_messages}}`, each flag false by default. Without it the user has no permissions. |
| `start` | `earliest`, `latest`, `{after: cursor}` or `{current: page token or null}`, with the cursor and the page token in their text forms |
| `groups` | Metadata change groups such as `[streams]`. Empty means every group. |

An agent gives a missing optional argument these values:

| Argument | Value when absent |
| --- | --- |
| `poll_messages`: `consumer`, `commit`, `max_wait_ms`, `min_count` | `{consumer: 0}`, `manual`, `0`, `1` |
| `build_reader`: `start`, `commit` | `next`, `manual` |
| `build_reader`, `build_consumer`: `max_wait_ms` | `0` |
| `build_consumer`: `count` | `1000` |
| `resolve_operation`: `deadline_ms` | `30000` |
| `create_topic`: `partitions_count` | `1`, the default of the Rust SDK |
| `create_topic`, `update_topic`: `message_expiry`, `max_topic_size` | the server default, or no change |
| `create_user`: `status`, `permissions` | `active`, no permissions |
| `get_metadata_changes`: `groups`, `limit` | every group, `100` |

Some methods need an agent capability. The orchestrator skips a test that needs a capability that the agent does
not announce:

| Capability | Methods |
| --- | --- |
| `reader` | `build_reader`, and `next` on a reader |
| `consumer` | `build_consumer`, and `next` on a consumer |
| `resolve_operation`, `abandon_operation` | The method of the same name |
| `raw_command`, `raw_command_replica` | `send_binary_request`, `send_binary_request_to_replica` |
| `describe_options`, `metadata_changes`, `connection_info` | `describe_options`, `get_metadata_changes`, `get_connection_info` |
| `cluster_metadata` | `get_cluster_metadata` |
| `wire_operation_ids` | None. The SDK uses the request number on the wire as the recovery id of 14006 to 14010, so a test can match the id against a frame `request`. |
| `client_rack` | None. The agent gives the `rack` of a client entity to the SDK client that it creates. |

## Canonical results

Every agent returns results in one JSON form. The orchestrator decodes each result into its form before it compares
values. A missing or unknown field fails the test, also for a field that the test does not name.
The forms are the types in `core/conformance/src/canonical.rs`. The Rust agent fills them in
`core/conformance/src/agent/forms.rs`.

Null and absent values:

- An answer always has its `result` key. A call without a result answers `"result": null`.
- A list is never null and never absent. An empty list is `[]`, so a Go nil slice or a list that Jackson or Codable
  drops still needs `[]`.
- `payload` is absent when the payload is not valid UTF-8. No other field of a form is ever absent.
- `permissions` of a user is an object, or null for a user without permissions.
- `expiry_at` of a personal access token is null for a token that never expires.
- `user_id` of a client info is null for a client that has not signed in, and `iggy_server_semver` of the stats is
  null for a version that is not a semantic version.
- Every other field is never null, except where the metadata changes fixture has a null, such as `next`.

- Field names follow the Rust SDK types.
- Sizes are byte counts in `size_bytes`, and timestamps are microseconds.
- Every u64 and u128 value is decimal text, because JavaScript and PHP round a JSON number above 2^53.
  The u64 fields of the forms are `available_memory`, `checksum`, `created_at`, `current_offset`, `expiry_at`,
  `free_disk_space`, `hits`, `memory_usage`, `messages_count`, `messages_size_bytes`, `misses`, `offset`,
  `open_files_count`, `open_files_limit`, `origin_timestamp`, `read_bytes`, `run_time`, `size_bytes`, `start_time`,
  `stored_offset`, `timestamp`, `total_disk_space`, `total_memory` and `written_bytes` (`RESULT_FIELDS` in
  `core/conformance/src/wire.rs`).
  A message id is a u128, so it is decimal text too.
- A message has `payload_hex`. If the payload is valid UTF-8, the message also has `payload` as text.
- An option map uses the HTTP JSON form of `core/common/fixtures/resource_options.json`:
  `{key: {value, kind, explicit}}`, with the value as reversible text.
- `headers` is a list in any order of `{key: {kind, value}, value: {kind, value}}`, each with the same reversible
  text. A key has a kind of its own, so a `raw` key and a `string` key with the same bytes are two headers. Match a
  list of more than one header with `$$unordered`.

| Form | Fields |
| --- | --- |
| identity | `user_id` |
| stream | `id`, `name`, `created_at`, `size_bytes`, `messages_count`, `topics_count`, `options` |
| stream details | the stream fields and `topics`, a list of topics |
| topic | `id`, `name`, `created_at`, `size_bytes`, `messages_count`, `partitions_count`, `options` |
| topic details | the topic fields and `partitions` |
| partition | `id`, `created_at`, `segments_count`, `current_offset`, `size_bytes`, `messages_count` |
| polled messages | `partition_id`, `current_offset`, `count`, `messages` |
| message | `offset`, `id`, `timestamp`, `origin_timestamp`, `checksum`, `payload`, `payload_hex`, `headers` (`key`, `value`) |
| consumer group | `id`, `name`, `partitions_count`, `members_count`, `members` (`id`, `partitions_count`, `partitions`) |
| consumer group summary | `id`, `name`, `partitions_count`, `members_count` |
| consumer offset | `partition_id`, `current_offset`, `stored_offset` |
| raw reply | `payload_hex` |
| option spec | `key`, `kind`, `updatable`, `resettable`, `secret`, `read_only`, `critical` |
| user details | `id`, `username`, `status`, `created_at`, `permissions` (`global` only, or null), `options` |
| user | `id`, `username`, `status`, `created_at`, `options` |
| personal access token | `name`, `expiry_at` in microseconds |
| raw personal access token | `token`, the secret that only the create returns |
| received message | `partition_id`, `message` |
| connection info | `server_address` |
| client info | `client_id`, `user_id`, `address`, `transport`, `consumer_groups_count` |
| client info details | the client info fields and `consumer_groups` (`stream_id`, `topic_id`, `group_id`) |
| stats | the stats fields below the table |
| snapshot | `payload_hex`, the archive that the server sent |
| page | `items`, a list of the item form, and `next`, the cursor text of the next page or null on the last page |
| cluster metadata | `name`, `nodes` (`replica_id`, `name`, `ip`, `endpoints` with `tcp`, `quic`, `http` and `websocket`, `role`, `status`). `role` is `leader` or `follower`, and `status` is the lowercase name of the node status, such as `healthy`. `ip` is the address that the node advertises to the client. |
| metadata changes | The HTTP JSON form that `core/common/fixtures/metadata_changes.json` calls `expected` |

The stats form has `process_id`, `cpu_usage`, `total_cpu_usage`, `memory_usage`, `total_memory`, `available_memory`,
`run_time`, `start_time`, `read_bytes`, `written_bytes`, `messages_size_bytes`, `streams_count`, `topics_count`,
`partitions_count`, `segments_count`, `messages_count`, `clients_count`, `consumer_groups_count`, `hostname`, `os_name`,
`os_version`, `kernel_version`, `iggy_server_version`, `iggy_server_semver`, `cache_metrics`, `threads_count`,
`free_disk_space`, `total_disk_space`, `open_files_count` and `open_files_limit`. Sizes are bytes, and `run_time` and
`start_time` are microseconds. `cache_metrics` is a list in any order of `{stream_id, topic_id, partition_id, hits,
misses, hit_ratio}`.

The `transport` of a client info is `TCP`, `QUIC`, `HTTP`, `WebSocket`, `IPC` or `Unknown`. If an SDK spells these
names another way, such as `tcp`, its agent writes them as the list gives them.

A metadata changes answer writes its u64 fields as decimal text: `created_at`, `expiry`, `head_op`, `oldest_op`, `op`,
`requested_op`, `retained_since`, `session`, `stream_created_op`, `timestamp`, `topic_created_op` and
`user_created_at` (`METADATA_FIELDS` in `core/conformance/src/wire.rs`). Its u128 fields stay 32 hex characters, as in
the fixture. The orchestrator turns the text into numbers, decodes the answer into the Rust `MetadataChanges` type
and encodes it back to the same JSON. Its records keep their fields at the top level, such as `kind`, `stream_id` and
`requested_op`, as in the fixture.

## Agent protocol

The orchestrator starts the agent as a child process.
Each side writes one JSON object per line. The agent writes its logs to stderr only.

The agent starts with a hello:

```json
{"hello": {"sdk": "go", "sdk_version": "0.12.0", "protocol": 1, "transports": ["tcp"], "capabilities": ["reader"]}}
```

Then the orchestrator writes requests, each with an `id`:

```text
{"id":1,"op":"create","kind":"client","entity":"client0","args":{"transport":"tcp","address":"127.0.0.1:8090","login":{"username":"iggy","password":"iggy"}}}
{"id":2,"op":"call","entity":"client0","method":"get_stream","args":{"stream_id":1}}
{"id":3,"op":"call","entity":"client0","method":"build_reader","args":{"stream_id":"orders","topic_id":"events"},"save_as":"reader0"}
{"id":4,"op":"start","task":"poll0","entity":"client0","method":"poll_messages","args":{"stream_id":"orders","topic_id":"events","partition_id":0,"strategy":{"offset":"9007199254740993"},"count":10}}
{"id":5,"op":"await","task":"poll0"}
{"id":6,"op":"cancel","task":"poll0"}
{"id":7,"op":"close","entity":"reader0"}
{"id":8,"op":"reset"}
```

The agent answers each request with exactly one of these lines:

```text
{"id":2,"result":{...}}
{"id":2,"error":{"code":40,"message":"Unauthenticated"}}
{"id":2,"error":{"code":14006,"operation_id":"7"}}
{"id":2,"unsupported":"the SDK has no partition reader"}
{"id":2,"failure":"cannot decode the arguments"}
```

`login` is null for a client that stays signed out.
`start` answers at once with a null result. `await` answers at the end of the task, with `elapsed_ms`, the
milliseconds from the start of the task to its end:

```text
{"id":5,"elapsed_ms":1004,"result":{...}}
```

The time bounds of an `await` count `elapsed_ms`, so calls between the start and the await do not move them.

Both sides write every u64 and u128 value of an argument or a result as decimal text, without a sign, padding or
leading zeros. The u64 arguments are `deadline_ms`, `expected_revision`, `expires_at_us`, `expiry`, `max_topic_size`,
`max_wait_ms`, `message_expiry`, `offset`, `operation`, `operation_id` and `timestamp`, as in `{offset: "7"}`
(`ARGUMENT_FIELDS` in `core/conformance/src/wire.rs`). `expiry`, `message_expiry` and `max_topic_size` also take a
keyword, which stays as it is. The orchestrator turns the text into numbers and back, so tests and captures keep a u64
as a number. It fails a result that has a number at a u64 field.
The `id` and `elapsed_ms` of a line are JSON numbers, which stay far below 2^53.

Rules for every agent:

1. Answer requests concurrently, and tag each answer with the `id` of its request.
2. Return an SDK error as its numeric code. For the errors 14006 to 14010, add `operation_id`, and for 14009 add
   `partition_id`. The judge fails an answer without them. The `operation_id` is the recovery id that the SDK
   reports, unchanged. If the SDK reports an error that has no Iggy code, return code 0 with its message. No
   `IggyError` has code 0, so the test fails, and the skip list can name the divergence. An argument that the SDK
   refuses itself, such as an empty name, is also an SDK error.
3. Answer `unsupported` for a method, an argument value, a transport or an entity kind that the SDK does not have.
   The orchestrator reports the test as a skip with that reason.
4. Answer `failure` for a fault of the agent itself, such as a result that it cannot write in its form. The
   orchestrator reports the test as an error.
5. On `reset`, cancel every task and every call in flight, and close every entity. A cancelled call can still make an
   entity, such as a client whose sign-in ends after the reset. Close that one too, so that the next test starts clean.
6. Never judge a result. Return what the SDK returned.

## Skips and divergences

`conformance/skips.toml` lists the skips that each SDK is allowed, and its known divergences.
A divergence is a test that fails because the SDK differs from the contract.

```toml
[[skip]]
sdk = "python"
test = "cluster/leader_redirection.yaml#A client of the follower moves to the leader."
capability = "connection_info"
issue = "https://github.com/apache/iggy/issues/1234"
reason = "The Python SDK has no get_connection_info"

[[divergence]]
sdk = "go"
test = "streams/stream_crud.yaml#Delete a stream."
operation = 2
answer = {error = {code = 1009}}
issue = "https://github.com/apache/iggy/issues/1235"
reason = "GetStream returns an error for a missing stream"
```

Every entry has an `issue` link of `https://github.com/apache/iggy/issues/` and a `reason`. With `--skips`, the
orchestrator applies these rules:

- A skip names its cause: the `capability` that the hello leaves out, or the `operation` that answered `unsupported`,
  counted from 0, or `create_entities`. A skip with another cause, or without an entry, fails the run.
- A skip for a missing topology or transport is a fact of the run. It never fails the run and needs no entry.
- A divergence names the `operation` where the test fails, `expect_frames` or `outcome`, and the `answer` of the SDK
  there. A failure at another stage or with another answer fails the run.
- The answer is an expectation. At an operation or in the outcome it names one of `result`, `error` (with its `code`)
  and `timeout` (the bound in milliseconds of a call without an answer). At `expect_frames` it names the first frame
  that does not match, as `{frame = {...}}`, and optionally its `index`, counted from 0. A frame count that differs
  comes first. Then the answer is the first extra frame. If the frames end too early, it is
  `{frame = {"$$type" = "null"}}`. An answer that matches any answer, such as `{}` or `{error = {}}`, fails the load.
- A listed test that passes fails the run, so the list can only shrink.
- A run without `--filter` fails on an entry whose test does not exist.

The JSON report of a run gives the `operation`, the `answer` and the `cause` of each failed or skipped test, and the
issue of its entry. The matrix and the JUnit report show a listed failure as `known` with its issue, apart from a new
failure. Test ids are relative to `--tests`, so a run of part of the corpus uses `--filter`, not another `--tests`
directory.

## Keep the suite honest

A suite only enforces what its runner asserts. These rules keep the assertions in one place:

1. The matcher and the result forms live only in the orchestrator.
2. People write the expected values. `record` output is a starting point. Review it before you commit it, or a bug of
   the Rust SDK becomes the contract.
3. Do not weaken a test or add a skip-list entry to make an SDK change pass. If the contract changes, give the reason
   in the pull request.
