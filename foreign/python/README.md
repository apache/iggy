<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-darkbg.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg">
    <img alt="Apache Iggy" src="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg" width="320">
  </picture>
</div>

# apache-iggy

[![discord-badge](https://img.shields.io/discord/1144142576266530928)](https://discord.gg/C5Sux5NcRa)

Apache Iggy is the persistent message streaming platform written in Rust, supporting QUIC, TCP and HTTP transport protocols, capable of processing millions of messages per second.

## Installation

### Basic Installation

```bash
# Using uv in an existing project
uv add apache-iggy

# Using pip
python3 -m venv .venv
source .venv/bin/activate
pip install apache-iggy
```

### Prerequisites

- Python 3.11+

Published wheels include the Rust extension; installing a wheel does not require
Rust. Building from source and running the development checks below also requires:

- Rust toolchain: `curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh`
- `uv`: `curl -LsSf https://astral.sh/uv/install.sh | sh`
- All checks tooling from [CONTRIBUTING.md](https://github.com/apache/iggy/blob/master/CONTRIBUTING.md).
- Docker

Use an SDK release compatible with your server. For unreleased changes, build
the SDK and server from the same source checkout.

### Local Development

**IMPORTANT: All commands are supposed to be ran from `foreign/python` unless it's specified to run in repository's root folder.**

1. Build a project for development

   With `uv`:

   ```bash
   # Create a venv
   uv venv

   # Sync the environment without updating it
   uv sync --frozen --all-extras --no-install-project

   # Build the project -- this builds the rust extension into the venv (debug profile) - re-run after any rust change
   uv run --no-sync maturin develop
   ```

   With `pip`:

   ```bash
   # Create a venv
   python3 -m venv .venv

   # Activate the venv
   source .venv/bin/activate

   # Install the dependencies
   pip install -e ".[all]"

   # Build the project -- this builds the rust extension into the venv (debug profile) - re-run after any rust change
   maturin develop
   ```

2. Run the server to be able to run the tests (this blocks the terminal - run steps 3-5 in a separate one). `--fresh` deletes `local_data/` on every run - drop it if you have existing data you want to keep.

   ```bash
   # run from the repository's root directory
   cargo run --bin iggy-server -- --with-default-root-credentials --fresh
   ```

3. Run the tests

   `uv`:

   ```bash
   uv run --no-sync pytest tests/ -v
   ```

   `pip`:

   ```bash
   pytest tests/ -v # make sure iggy-server is running and the venv is activated
   ```

4. To update the stubs, after changing the pyo3 API surface, use

   ```bash
   # run from foreign/python
   cargo run --bin stub_gen
   ```

5. Before committing, test the pre-commit and pre-push hooks. `prek` only inspects staged content, so stage your work first:

   ```bash
   git add -A
   prek run # runs pre-commit hooks
   prek run --hook-stage pre-push
   # if a hook modifies files, re-run `git add -A` and `prek run`.
   ```

   These are some of the essential commands prek is running, so it's recommended to run them manually before
running prek / committing / pushing. This list is not exhaustive and other hook failures are possible.

   ```bash
   uv run --no-sync ruff format .
   ```

   ```bash
   uv run --no-sync ruff check --fix .
   ```

   ```bash
   cargo fmt --manifest-path Cargo.toml
   ```

   ```bash
   cargo clippy --manifest-path Cargo.toml --all-targets --all-features -- -D warnings
   ```

   ```bash
   # run from the repository's root directory
   ./scripts/ci/markdownlint.sh --fix foreign/python/README.md # read the diff after applying this, sometimes it gives unwanted results, e.g. messing up enumerations
   ```

## Client Configuration

`IggyClient` takes a server address, a `TcpConfig`, a `QuicConfig`, an
`HttpConfig`, or a `WebSocketConfig`:

```python
import asyncio
from datetime import timedelta

from apache_iggy import AutoLogin, IggyClient, TcpConfig, TcpReconnectionConfig


async def main():
    client = IggyClient(
        TcpConfig(
            server_address="127.0.0.1:8090",
            auto_login=AutoLogin.username_password("iggy", "iggy"),
            reconnection=TcpReconnectionConfig(
                enabled=True,
                max_retries=10,
                interval=timedelta(seconds=2),
                reestablish_after=timedelta(seconds=30),
            ),
            heartbeat_interval=timedelta(seconds=5),
            # tls_enabled=True,
            # tls_domain="localhost",
            # tls_ca_file="../../core/certs/iggy_ca_cert.pem",
            # tls_validate_certificate=True,
            # nodelay=True,
        )
    )
    await client.connect()


asyncio.run(main())
```

`IggyClient(...)` also accepts a `QuicConfig` for the QUIC transport, an
`HttpConfig` for the HTTP transport, and a `WebSocketConfig` for the WebSocket
transport. `examples/python/getting-started/producer.py` shows each swap in
context.

Binary sessions survive transport loss. Reconnection binds the retained session before attempting a fresh login.

With server 0.10.1-edge.2, a password change keeps the binary session that submitted it and ends the account's other sessions. Deleting or expiring a personal access token ends access for the sessions opened with it. A valid personal access token can open a new session after a password change. Logout, lease expiry and account deactivation also end session access.

`HttpConfig` differs from TCP in two ways. There is no reconnection policy and no
`AutoLogin`: `connect()` does not dial over HTTP, but it does start the
heartbeat that `heartbeat_interval` configures, so call it and then
`login_user(...)`. And HTTP is single-consumer only: `consumer_group(...)`, and
`poll_messages(...)` or `reader(...)` with a `Consumer.Group(...)`, fail with
`Feature is unavailable` (code 5). Use `Consumer.Single(...)`. Delivery is
also at-least-once: the default `retries=3` replays the full request body, so a
send whose response was lost is applied twice, and only `retries=0` opts out.

```python
import asyncio

from apache_iggy import HttpConfig, IggyClient


async def main():
    client = IggyClient(HttpConfig(api_url="http://127.0.0.1:3000"))
    await client.connect()
    await client.login_user("iggy", "iggy")


asyncio.run(main())
```

### Deprecated connection-string keys

`IggyClient.from_connection_string()` uses the Rust SDK connection-string format.
Use the canonical keys in new connection strings. Existing strings can still
use these aliases.

| Transport | Deprecated key | Canonical key |
| --- | --- | --- |
| TCP and WebSocket | `reconnection_retries` | `reconnection_max_retries` |
| QUIC | `reconnection_reestablish_after` | `reestablish_after` |
| QUIC | `validate_certificate` | `tls_validate_certificate` |

When a key or its alias appears more than once, the last occurrence wins.
A malformed value fails even if a later occurrence would override it.

## Stream, Topic and User Options

`create_stream`, `create_topic` and `create_user` take typed options: `StreamOptions`, `TopicOptions` and `UserOptions`. Updates are patches: `update_stream`, `update_topic` and `update_user` change only the fields you pass, and `reset` returns keys to their server defaults.

`create_stream`, `create_topic`, `create_consumer_group` and `create_user` resolve to the created `StreamDetails`, `TopicDetails`, `ConsumerGroupDetails` and `UserInfoDetails`. The created id and name are ready to use. The `create_topic` reply reports one empty segment per partition. The offset, size and message count are zero.

A topic's `message_expiry`, `max_topic_size`, `local_retention_age` and `local_retention_size` are the only resettable keys. `tiered_storage` can only be turned on by an update, never off. Settings such as the compression algorithm are fixed at creation and have no update field. `describe_options("stream" | "topic" | "user")` reports which keys are updatable, resettable, secret or read-only.

A geo topic (`topic_type=TopicType.Geo`) also takes six durations as `datetime.timedelta`:
`fresh_upload_interval`, `consumer_offset_upload_interval`, `positions_publish_interval`,
`tombstone_grace`, `positions_resume_timeout` and `long_term_rewrite_max_interval`. Each overrides
the server setting of the same name on every node. Zero is a value, and a topic that does not set
one reads it as `None`. `update_topic` can change them, and none of them can be reset. A normal
topic refuses them with an `OptionError` of kind `"invalid_option_value"`.

Any topic takes two byte sizes as `int`. `read_cache_size` is the memory each node keeps for what
the topic's reads fetch from the object store, divided between its partitions, and zero keeps
nothing they fetch. `read_ahead` is the most bytes readahead fetches in front of a sequential
reader of the topic, and zero turns readahead off. A topic that does not set one reads it as
`None`, and each node applies its `[tiered_storage]` setting of the same name. `update_topic` can
change both on any topic, a geo topic included, but cannot reset them. On a geo topic, these and
the six durations are the only options an update changes.

The update methods also take `options` and `raw_reset`, which send keys and reset names verbatim, so a key newer than this build can be set or reset. The server decides those. A refused option raises `OptionError`, a `RuntimeError` whose `code` and `kind` name the refusal, for example `4103` and `"option_not_updatable"`, the same on every transport.

Root user rename and status refusals also raise `OptionError` with code `4108` and kind `"cannot_modify_root_user"`.

```python
import asyncio
import secrets
from datetime import timedelta

from apache_iggy import (
    IggyClient,
    IggyExpiry,
    OptionKey,
    StreamOptions,
    TopicOptions,
    encryption_key_fingerprint,
)


async def main():
    client = IggyClient.from_connection_string("iggy+tcp://iggy:iggy@127.0.0.1:8090")
    await client.connect()

    key = secrets.token_bytes(32)
    stream = await client.create_stream("orders", StreamOptions(encryption_key=key))
    assert stream.encryption_key_source == "stream"
    assert stream.encryption_key_fingerprint == encryption_key_fingerprint(key)

    topic = await client.create_topic(
        "orders",
        "created",
        TopicOptions(
            partitions_count=3,
            compression_algorithm="gzip",
            message_expiry=IggyExpiry.ExpireDuration(timedelta(days=7)),
        ),
    )
    assert topic.partitions_count == 3
    await client.update_topic(
        "orders",
        "created",
        message_expiry=IggyExpiry.ExpireDuration(timedelta(days=1)),
        reset=[OptionKey.MaxTopicSize],
    )
    await client.update_stream("orders", name="orders-v2")


asyncio.run(main())
```

A stream encryption key must be 32 random bytes, given as `bytes` or as their canonical base64 text. The key travels inside the create request over whatever transport the client uses, so protecting it in transit with TLS is your responsibility.

The server never returns the key, only `encryption_key_source`, `encryption_key_fingerprint` and `encryption_kek_fingerprints`. Without a key, a server with encryption enabled generates one for the stream and reports the source `"server"`. An invalid key raises `ValueError` before anything is sent, and no repr or error message contains it.

## List Pages

`get_streams`, `get_topics`, `get_consumer_groups` and `get_users` return a whole list in id order. The list is read in pages of 1,000 items, so the result is not one consistent read. An entity that someone creates or deletes during the read can appear or not appear.

`get_streams_page`, `get_topics_page`, `get_partitions_page`, `get_consumer_groups_page` and `get_users_page` return one page. To read the next page, call the method again with the same arguments and the `next` of the page as `cursor`. A page can be empty and still have a `next`.

```python
import asyncio

from apache_iggy import IggyClient, PageOrder


async def main():
    client = IggyClient.from_connection_string("iggy+tcp://iggy:iggy@127.0.0.1:8090")
    await client.connect()

    cursor = None
    while True:
        page = await client.get_streams_page(
            order=PageOrder.Created, name="orders", cursor=cursor
        )
        for stream in page.items:
            print(stream.id, stream.name)
        if page.next is None:
            break
        cursor = page.next


asyncio.run(main())
```

`order` selects `PageOrder.Id`, the default, or `PageOrder.Created`, and `descending=True` reverses it. `limit` sets the size of a page, from 1 to 1000, and is 100 by default. `name` keeps the entries whose name holds the text, case-sensitive. A partition has no name, so `get_partitions_page` takes no `name`.

A cursor is the `pg1_` text that the HTTP API and the CLI use. Before it sends anything, the client refuses a cursor or a query that breaks the page rules. It raises `IggyError` with the invalid command code (3). Examples are a bad cursor text, a limit of 0 or above 1000, and a name that is empty or longer than 255 bytes. A `limit` outside the unsigned 32-bit range raises `OverflowError` instead.

The server refuses a cursor that it cannot use, such as the cursor of another order, also with invalid command. Over HTTP, a refusal from the server raises `IggyError` with code 300 (HTTP response error), and its message holds the server error body.

## Metadata Changes

`get_metadata_changes` reads the node's change log: one record per public result of a committed metadata operation, such as a stream created, a topic renamed, a user's permissions changed or a session closed. A mirror keeps a cursor, asks for the records after it, and stores the returned `next` cursor. The call needs root or the global `manage_servers` permission. A query the server would refuse raises `IggyError` with the invalid command code before anything is sent.

```python
import asyncio

from apache_iggy import (
    IggyClient,
    MetadataChangeGroup,
    MetadataChangeStart,
    MetadataChangeStatus,
)


async def follow(client, groups):
    start = MetadataChangeStart.Earliest()
    while True:
        page = await client.get_metadata_changes(start, groups=groups)
        if page.status == MetadataChangeStatus.Ok:
            for record in page.records:
                print(record.op, record.actor_user_id, record.kind, record.change)
            if page.next is not None:
                start = MetadataChangeStart.After(page.next)
            if not page.has_more:
                await asyncio.sleep(1)
        elif page.status == MetadataChangeStatus.Behind:
            await asyncio.sleep(0.1)
        else:
            start = await rebuild(client, groups)


async def rebuild(client, groups):
    """Pages the current state, then returns the position to follow from."""
    start = MetadataChangeStart.Current()
    while True:
        page = await client.get_metadata_changes(start, groups=groups)
        if page.status == MetadataChangeStatus.Behind:
            await asyncio.sleep(0.1)
            continue
        if page.status != MetadataChangeStatus.Ok:
            start = MetadataChangeStart.Current()
            continue
        for item in page.items:
            print(item.group, item.body)
        if page.current_page_token is not None:
            start = MetadataChangeStart.Current(page.current_page_token)
        elif page.next is not None:
            return MetadataChangeStart.After(page.next)
        else:
            start = MetadataChangeStart.Current()


async def main():
    client = IggyClient.from_connection_string("iggy+tcp://iggy:iggy@127.0.0.1:8090")
    await client.connect()
    await follow(client, [MetadataChangeGroup.Streams, MetadataChangeGroup.Topics])


asyncio.run(main())
```

`Expired` means the log no longer holds the history after the cursor, and `Reset` means the cursor belongs to another history, for example after the data directory was rebuilt. Either way the mirror rebuilds from current state pages and then follows the changes after the anchor they return.

Current pages need the parent groups of every selected group, for example `Topics` with `Streams`. Keep a rebuilt state private until a change page answers `Ok` with `has_more` false and a `head_op` at or above the last current page's.

`record.kind` names the body in `record.change`, for example a `MetadataStreamChange` for `StreamCreated` and `StreamUpdated`. A record or item this build does not know has `kind` or `group` set to `None` and a `MetadataUnknownChange` or `MetadataUnknownItem` body with its codes and raw body, so a mirror can stop there rather than skip a change. Stream, topic and user bodies expose `options` and `derived_options` as `StreamDetails` does: a stream's key source and fingerprints, never its key.

`str()` of a cursor gives its `mc1_` text and of a page token its `cs1_` text, and `MetadataChangeCursor.parse` and `MetadataCurrentPageToken.parse` read them back, so a mirror can store its position as a string. Log ids, checksums and client ids are Python ints.

## Raw Commands

`send_binary_request(code, payload)` sends a command code with a payload and returns the raw response bytes. `send_binary_request_to_replica(code, payload, replica_id)` sends it to one node of a cluster, named by the replica id that cluster metadata returns.

Each node answers non-replicated commands such as `GetStats` from its own state, so this reads the state of that node. Replicated commands, polls, consumer-offset reads and session-control codes raise an invalid-command error before anything is sent. An id that cluster metadata does not name raises an invalid-identifier error. An unreachable node is retried until the request timeout, and a `NotPrimary` reply is raised rather than sent to another node. HTTP does not support raw commands.

## High-Level Producer

The Python high-level producer API is a port of the Rust high-level producer
API. For detailed producer semantics and configuration guidance, see the
[Rust high-level SDK documentation](https://iggy.apache.org/docs/sdk/rust/high-level-sdk/).

Use `IggyClient.producer()` when an application repeatedly publishes to one
stream and topic. Producer creation is asynchronous because it initializes the
destination before returning. By default, it creates a missing stream and topic,
uses balanced partitioning and sends directly in batches of up to 1,000 messages.
The binary driver retries each chunk within one 30-second deadline, preserving
its request identity. The producer adds no retry under a new identity.

The default mode is direct. Pass `BackgroundProducerConfig` to queue sends on
background workers instead.

```python
import asyncio
from datetime import timedelta

from apache_iggy import DirectProducerConfig, IggyClient, Partitioning, SendMessage


async def main():
    client = IggyClient.from_connection_string("iggy+tcp://iggy:iggy@127.0.0.1:8090")
    await client.connect()

    producer = await client.producer(
        "orders",
        "created",
        partitioning=Partitioning.balanced(),
        mode=DirectProducerConfig(
            batch_length=500,
            linger_time=timedelta(milliseconds=5),
        ),
        create_stream_if_not_exists=True,
        create_topic_if_not_exists=True,
        topic_partitions_count=3,
        topic_message_expiry=None,
        topic_max_size=None,
    )

    async with producer:
        await producer.send_one(SendMessage("order-1"))
        response = await producer.send(SendMessage.batch(["order-2", "order-3"]))
        print(f"Received {len(response.confirmations)} partition confirmations")


asyncio.run(main())
```

The producer is bound to the stream and topic passed to `producer()`. Use
`send_with_partitioning(messages, partitioning)` to override its partitioning
strategy for one call, or `send_to(stream, topic, messages, partitioning)` to
send to another existing destination. `send_to()` does not create or initialize
that destination.

Binary transports retain the original request identity after an uncertain
exchange. Persisted sends also provide crash-safe retry receipts; weaker topic
policies can lose data and receipts on a crash. HTTP NoAck confirms dispatch
only. An application resend creates a new request and can duplicate messages.

Mutation retries belong to the shared client driver. The producer no longer accepts
`send_retries` or `send_retry_interval`; passing either raises `TypeError`. HTTP
keeps its configured HTTP retry policy and does not support operation recovery.
HTTP 503 `relay_refused` follows that policy; the Rust-backed HTTP retry schedule
does not use the server's `Retry-After` header.

On a multi-node cluster, an HTTP call often reaches a node that is not the
partition primary. For message sends, polls and consumer offset calls, that
node relays the call to the primary. The relay needs identical `http.jwt`
secrets or `cluster.auth` on every node. Without that key material, these calls
answer 503 with code 58. See
[HTTP routing and backpressure](../../core/server/README.md#http-routing-and-backpressure).

Receipt access follows the server's [session and revocation policy](../../core/server/README.md#sessions-and-retry-receipts).
An unresolved operation cannot recover its receipt after its original session
ends, even after a new login or account reactivation. A fresh send can duplicate
that operation.

Each node counts the messages in its stream, topic and system stats. After a
successful send, a node that is not the partition primary shows the new count
only after the next prepare or commit broadcast. When no other write follows,
this delay is at most `cluster.commit_busy_heartbeat_interval` (500 ms by default).
See [metadata freshness and counters](../../core/server/README.md#metadata-freshness-and-counters).

Every error that the Rust SDK reports reaches Python as `IggyError`, a `RuntimeError` subclass. Its `code` is the numeric Iggy error code, the same code that the other SDKs report, and its message is the SDK's error text, so branch on `code` rather than on the message. These codes tell what happened to a request that did not complete:

- 58 (`TransientNotAccepted`): the server did not admit the request, so a retry is safe.
- 4109 (`FreeSpaceReserveReached`): the free space on the data disk of the partition primary would fall below `[node] free_space_reserve` once the batch is written, and the partition committed nothing of it. Before it returns 4109, the TCP, QUIC and WebSocket clients send the request again until the request deadline, and the HTTP client until its 30-second retry budget ends. The HTTP `retries` setting does not limit these resends. A retry is safe, and it succeeds once the space returns.
  A topic in the `geo` mode stores the batch in the object store before the reserve check, so an origin recovery with `[geo] recover_unproven` can take back the refused batch and its retry.
- 57 (`TransientNotCommitted`): the outcome is unknown, and the server possibly applied the write. Read the state before you write it again.
- 40 (`Unauthenticated`): the request needs a session. Sign in, then retry.

An empty payload is valid, so `Message("")` no longer raises `ValueError`. A poll reply that does not decode raises code 4021 (`CannotReadMessagePayload`) instead of 4025, and no call raises 4024 or 4025.

`OptionError`, `PendingOperationError`, `ProducerSendError` and `ReadError` are `IggyError` subclasses. An error that the binding raises itself, such as a `ValueError`, a `TypeError`, or a plain `RuntimeError` for an invalid argument or a shut-down producer, is not an `IggyError` and carries no code.

`PendingOperationError` exposes the exact integer `operation_id`, the numeric
`code`, and `kind` (`"uncertain"`, `"lane_blocked"`, `"fetch_progress_uncertain"`,
or `"not_retained"`). Its
`partition_id` names the blocked partition of a fetch, or is `None` for other
pending operations. On the
same live client, `await client.resolve_operation(operation_id,
timeout=timedelta(seconds=30))` replays the original operation. A committed
business rejection raises its original error and releases the lane; uncertainty
keeps the operation retained. The default timeout is 30 seconds; it must be a
positive `timedelta`. `await client.abandon_operation(operation_id)` releases the
lane without establishing whether the operation committed. A session reset
forgets replayable retained mutations, so their recovery must use the original session.
The client keeps the proved outcomes of its last `max_operations` replays, also
across a session reset. A later `resolve_operation` of a proved operation
returns the same outcome without a request.

A committing fetch with an unknown outcome raises code 14010 and kind `"fetch_progress_uncertain"`. Its local ID and affected progress blocks survive reconnect and session replacement.

`resolve_operation` returns the same error without sending anything. A definitive late binary reply releases the block. Otherwise `abandon_operation` releases all affected partitions without stopping the server request. If the reply arrived first, abandonment raises `PendingOperationError` with kind `not_retained` (14008).

GetOffset and stateless reads remain available for inspection. Raw partial replies preserve their wire section statuses. A later progress call on an affected target raises code 14009 with its partition and recovery ID. Consumers report the block and stop affected targets. Abandon explicitly before starting a replacement consumer.

`TcpConfig`, `QuicConfig`, and `WebSocketConfig` accept `pending_operations=
PendingOperationsConfig(max_operations=256, max_bytes=64 * 1024 * 1024)`. These
client-wide defaults bound active and retained mutations across every partition.
Committing fetch reservations and retained progress blocks use a separate pool
with those same limits, charging target metadata rather than replay frames.
Admission waits before allocating a request ID. Queued writer frames keep their
bytes charged until their last reference is released, even after abandonment.
TCP, QUIC and WebSocket connection strings accept `max_pending_operations` and
`max_pending_operation_bytes` as positive integers, for example
`iggy+tcp://iggy:iggy@localhost:8090?max_pending_operations=256&max_pending_operation_bytes=67108864`.

A failed direct send raises `ProducerSendError`, an `IggyError` with code 4056 (`ProducerSendFailed`). Its `cause` property contains the underlying error text, and its `__cause__` is the `IggyError` that ended the send, a structured `PendingOperationError` when applicable.

The optional `operation_id` of a `ProducerSendError` identifies the retained send to resolve or abandon. Its
`committed` property contains confirmations from completed chunks, and `failed`
contains the remaining messages without usable confirmations. For an `uncertain`
cause, the first `uncertain` messages of `failed` form one chunk that may already
have committed. Resolve its `operation_id` without submitting that chunk as a new
send. A cause with code 57 retains no operation, yet its first `uncertain` messages may also have committed. For any other cause, `uncertain` is zero. For `lane_blocked`,
none of `failed` was sent: the ID names an earlier operation to resolve before
retrying. Abandonment or a session reset discards retained results, and
`not_retained` does not prove non-commit. Resubmitting an uncertain chunk can
duplicate messages. Before any safe resubmission, restore payloads changed by
encryption.

### Background Mode

A successful background send means the dispatcher accepted the messages. The worker writes them later, so all four send methods return a `SendMessagesResponse` with an empty `confirmations` list. Cancelling the wait leaves accepted messages in the queue.

When the queue has room, a send can complete immediately. A loop that awaits each send periodically yields to asyncio so timers, cancellation and shutdown can run even if the queue never fills.

```python
from datetime import timedelta

from apache_iggy import (
    BackgroundProducerConfig,
    BackpressureMode,
    ProducerSharding,
    SendMessage,
)

producer = await client.producer(
    "orders",
    "created",
    mode=BackgroundProducerConfig(
        num_shards=4,
        linger_time=timedelta(milliseconds=10),
        batch_size=1024 * 1024,
        batch_length=100,
        max_buffer_size=32 * 1024 * 1024,
        failure_mode=BackpressureMode.block_with_timeout(timedelta(seconds=1)),
        max_in_flight=4,
        sharding=ProducerSharding.ORDERED,
    ),
)

async with producer:
    accepted = await producer.send_one(SendMessage("order-1"))
    assert accepted.confirmations == []
```

Each shard flushes when any configured condition is met: `batch_length` queued
send calls, `batch_size` reported bytes, or `linger_time` since the first send
entered an empty buffer. `batch_length` counts calls, not individual messages.
Zero disables either batching threshold, while a zero linger flushes as soon as
the worker receives a send.

`ProducerSharding.ORDERED` hashes the stream/topic destination so its sends use
one worker, which writes the sends of each partition in dispatch order and
different partitions independently. `ProducerSharding.BALANCED`
assigns consecutive sends round-robin across the shards for throughput; ordering
for one destination is not guaranteed.

`max_buffer_size` bounds bytes queued or in flight across the whole producer.
When it is full, `BackpressureMode.block()` waits indefinitely,
`block_with_timeout(duration)` waits up to that duration, and
`fail_immediately()` raises `RuntimeError` without accepting the batch. A single
batch larger than the whole budget always fails. A zero byte budget is
unlimited. `max_in_flight` separately bounds concurrent write requests across
all shards. The default zero sets no bound, so a partition that answers late
holds up only its own sends; one writes a single request at a time.

Binary driver retries and transport reconnection happen inside background workers.
A write that the server refused without committing it, with code 58 or 4109,
goes out again after a pause until the partition accepts it or `shutdown()`
starts. A 4109 refusal repeats until the batch fits on the data disk of the
partition primary above `[node] free_space_reserve`. A write whose outcome stays
unknown is replayed until a replay proves its commit. The write keeps its
partition and its buffer space meanwhile, so the later sends of that partition
wait, and a `BackpressureMode.block()` send can wait as long. The Python API
does not currently expose a background error callback, so a write that fails for
good, or fails once shutdown starts, is logged by the Rust SDK and its messages
are dropped from the worker queue. An uncertain chunk remains retained by the
client for recovery; it may already have committed.

See the complete runnable
[`background_producer.py`](../../examples/python/high-level/background_producer.py)
example for all background configuration fields and deterministic shutdown.

Prefer `async with` or call `await producer.shutdown()` in a `finally` block. Shutdown wakes workers to flush pending batches before it waits for active sends. It then drains the queues and waits for workers to finish their write attempts. A successful shutdown does not guarantee delivery. A worker can discard a failed write. Dropping a background producer without shutdown can lose buffered messages.

If a caller cancels or times out, shutdown continues. Await `producer.shutdown()` again to wait for the same result. Later sends raise `RuntimeError`.

## Reading Messages

`poll_messages()` reads one batch of one partition. `PollOptions` sets the
limits of the read and who stores its offset. The default `PollOptions()`
returns at most 1,000 messages and 1 MiB, answers at once and stores no offset.
A first message larger than `max_bytes` comes alone in its own batch. To read on, pass `continuation()` of the batch as the next
`polling_strategy`.

```python
import asyncio

from apache_iggy import Consumer, IggyClient, PollingStrategy, PollOptions


async def main():
    client = IggyClient.from_connection_string("iggy+tcp://iggy:iggy@127.0.0.1:8090")
    await client.connect()

    strategy = PollingStrategy.First()
    for _ in range(3):
        polled = await client.poll_messages(
            "orders",
            "created",
            partition_id=0,
            consumer=Consumer.Single("billing"),
            polling_strategy=strategy,
            options=PollOptions(count=100),
        )
        for message in polled.messages:
            print(message.offset(), message.payload())
        strategy = polled.continuation()


asyncio.run(main())
```

A continuation keeps the partition history of its batch. If the partition was deleted and created again, the next poll raises `HistoryUnavailable` (87). With `PollOptions(commit=CommitPolicy.OnRead())`, the server stores the offset of the last message as part of the reply, so `PollingStrategy.Next()` reads on after a restart.

A lost reply blocks `Next` polls, polls that commit offsets and offset writes until a definitive late binary reply or `abandon_operation()` releases the block. Reads from an explicit offset without auto-commit still work. Only a reader or consumer can count messages for `CommitPolicy.Auto`, so `poll_messages()` refuses it.

`reader()`, `consumer_group()`, `geo_consumer_group()` and `consumer()` return coroutines that start on the first await and can be awaited once. A geo consumer starts shadow discovery on the first read.

If you cancel an open in progress, it finishes in the background. The SDK attempts to leave any group it joined for that call and preserves an existing membership. A lost join reply can leave the outcome unknown. In that case the call raises its error and the member can remain until the session ends.

A `PartitionReader` prefetches batches and tracks the position of each partition. A `Consumer.Single` reads the `partitions` that you pass. A `Consumer.Group` reads the partitions that the server assigns to it. `next()` returns a nonempty batch from one partition. The default options wait up to five seconds per request, but `next()` has no time limit. Use `asyncio.wait_for()` to limit the wait. Cancelling `next()` leaves the batch in the reader.

Use `async with` or call `close()` when you finish. Every close waits for pending `next()` and `commit()` calls, including a pending `async for` step. Cancel them first because they can wait indefinitely. Read deadlines limit only the wait for outstanding `OnRead` replies. Offset writes and leaving the group can take longer.

Concurrent and repeated calls to `close()` share the same result, including errors. If you cancel a close, it continues in the background. `commit()` stores the offset of a checkpoint. `delete_consumer_position()` deletes the offset stored for its partition.

When `commit()` gets `ConsumerGroupPartitionNotOwned` (5009) for a partition that the reader still has, it reads the owner of the partition again. The server can refuse that read for a short time. The reader retries after each refusal without a time limit. Use `asyncio.wait_for()` to bound the wait. Cancelling `commit()` stops further requests. A write already sent can still take effect.

```python
from apache_iggy import Consumer, IggyClient, PollingStrategy


async def read_batches(client: IggyClient):
    reader = await client.reader(
        "orders",
        "created",
        consumer=Consumer.Single("billing"),
        partitions=[0, 1, 2],
        start=PollingStrategy.First(),
    )
    try:
        for _ in range(10):
            batch = await reader.next()
            for message in batch.messages:
                print(batch.partition_id, message.offset(), message.payload())
            await reader.commit(batch.messages[-1].checkpoint())
    finally:
        await reader.close()
```

`consumer_group()` returns an `IggyConsumer` that joins a group and yields one message at a time. Pass the commit policy as `options=PollOptions(commit=CommitPolicy.OnRead())` to `reader()` or as `poll_options=PollOptions(commit=CommitPolicy.OnRead())` to `consumer_group()`.

With the default `CommitPolicy.Manual()`, commit each checkpoint after processing. With `CommitPolicy.OnRead()`, the server stores the offset of each read. A crash or exit without `close()` or `shutdown()` can skip prefetched batches up to the effective budget, which holds at least 32 batches.

`CommitPolicy.Auto(AutoCommit(...))` stores the latest counted position at an interval, on a `CommitEvery` event and on shutdown. `AutoCommit.default()` stores every 10,000 messages or five seconds after processing. `CommitAfter.Delivery` counts messages on delivery and `CommitAfter.Marked` counts them when you call `mark(checkpoint)`.

With `CommitAfter.Processing`, a callback exception stops `consume_messages()` and leaves the message uncounted. Continuing with the same consumer can commit past it. To replay it, seek to its offset or start a new consumer with `Next` in the same group before any later commit. Under other commit policies, callback exceptions are logged to `logging.getLogger("apache_iggy")` and consumption continues.

Use `async with` or call `shutdown()` before dropping the consumer. Shutdown waits up to five seconds by default for automatic offset stores. Set `offset_drain_timeout` on `consumer_group()` to change this wait. Zero skips the final flush. Manual commits remain your responsibility. The SDK logs a failed group leave without returning it as a shutdown error.

Concurrent and repeated calls share the result, including errors. If a call is cancelled or times out, shutdown continues in the background. Await `shutdown()` again to observe the result.

A timeout before dispatch raises `TransientNotAccepted`. If a store may have committed, the reader
or consumer abandons the uncertain store on the client and raises `TransientNotCommitted` without an
operation ID (raw client offset writes still raise `PendingOperationError` with kind `uncertain` and
a resolvable operation ID). Closing the reader and leaving the group still run after the wait
expires.

`shutdown()` ends a waiting `async for`. You can call `seek()` while another task waits for the next message from `iter_messages()` on an idle topic. During a `consume_messages()` run, `seek()` raises `RuntimeError`. Once shutdown starts, a seek raises `InvalidConfiguration` (2). An `OnRead` store or delete already sent can still change the stored position.

A `consume_messages()` callback must return an awaitable. Use `async def` or return a coroutine from a plain function. A plain function runs on a worker thread, so call `shutdown_event.set()` in the coroutine. Both inherit the active run's context. Inside a callback, calling `shutdown()`, seeking, starting another run or iterating the same consumer raises `RuntimeError`. Set the shutdown event or cancel the run instead. A task started inside the callback can call `shutdown()` once the run ends.

```python
from apache_iggy import IggyClient


async def consume(client: IggyClient):
    consumer = await client.consumer_group("billing", "orders", "created")
    try:
        async for message in consumer.iter_messages():
            print(message.partition_id(), message.offset(), message.payload())
            await consumer.commit(message.checkpoint())
    finally:
        await consumer.shutdown()
```

A failed read of a reader or a consumer raises `ReadError`. Its `partition_id`
names the partition, or is `None` for the whole reader, and `error` is the
underlying `IggyError`. The reader or the consumer stays usable and retries by
itself. A partition that was deleted and created again stops with
`HistoryUnavailable` (87) until `seek(partition_id, start)` picks a new start.
`consume_messages()` then raises the error and stops. Call it again after the
seek. If a message does not decode, pass `skip` to `seek()` to read past it.
After a lost poll, `FetchProgressUncertain` (14010) can report the inclusive skipped range in `lost` as `(first, last)`. The gap can include offsets lost to retention or a refusal and offsets another member processed. If `revoked` is also true, the lost poll committed the range before a rebalance moved the partition and no member delivers it automatically. Read again without abandoning or seeking to receive any retained batch and then any error that stopped the partition.

If `ReadError.revoked` is true, the unresolved read belongs to an assignment that
ended. Resume consumption without abandoning or seeking. `first_missing` gives the
first potentially missing offset when known. For a stopped partition with
`first_missing`, after any needed `abandon_operation()`, call
`seek(partition_id, PollingStrategy.Offset(first_missing))` to read the range
again or `seek(partition_id, PollingStrategy.Next())` to skip it. For a blocked
partition (`PartitionLaneBlocked`), the operation ID can name an offset store or
delete rather than a committing read, and `abandon_operation()` discards an
unresolved write without proving its outcome. Call
`await client.resolve_operation(operation_id, timeout=timeout)` first to prove an
offset write and release the block (for a committing read it raises
`FetchProgressUncertain` without I/O; over HTTP it raises `FeatureUnavailable`).
Call `abandon_operation()` only for a committing read or when you accept dropping
an unresolved write, and then call `seek()`. If a late binary reply or resolution
released the block first, abandonment raises `PendingOperationError` with kind
`not_retained`. Still call `seek()`.

An `async with` block calls `shutdown()` on an `IggyConsumer` or `IggyGeoConsumer` and `close()` on a `PartitionReader`. If both the block and cleanup fail, the SDK logs the cleanup error to `logging.getLogger("apache_iggy")` and propagates the block exception. A cleanup error alone propagates to the caller.

## Interpreter Exit and Process Forking

Before the interpreter exits, shut the SDK down: await `shutdown()` on each
consumer and producer, and `close()` on each reader.

The SDK registers an `atexit` handler on first import. Once it runs, SDK threads stop handing results to Python. Calls in flight can stay pending and `consume_messages()` stops invoking callbacks. New operations that need the SDK runtime raise `RuntimeError` on every thread, including the main thread. A coroutine checks when it starts. Local operations such as constructing a `SendMessage` do not need the runtime.

Python runs `atexit` handlers in reverse order of registration. Import `apache_iggy` before registering cleanup handlers or shut down the SDK before interpreter exit.

The extension starts its Tokio runtime on demand. A child created by `os.fork()` inherits the parent's file descriptors without its runtime threads. After the parent starts the runtime, calls that need it raise `RuntimeError` in the child. This check covers calls only. Destroying inherited SDK objects can still block on locks held at the fork. Use the `"spawn"` or `"forkserver"` start method with `multiprocessing`, or fork before the parent starts the runtime.

## Examples

Refer to the [examples/python/](https://github.com/apache/iggy/tree/master/examples/python) directory for usage examples.

## Contributing

See [CONTRIBUTING.md](https://github.com/apache/iggy/blob/master/CONTRIBUTING.md) for contribution guidelines.

## License

Licensed under the Apache License 2.0. See [LICENSE](https://github.com/apache/iggy/blob/master/foreign/python/LICENSE) for details.
