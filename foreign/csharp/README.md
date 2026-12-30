<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-darkbg.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg">
    <img alt="Apache Iggy" src="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg" width="320">
  </picture>
</div>

# C# SDK for [Iggy](https://github.com/apache/iggy) [![Nuget (with prereleases)](https://img.shields.io/nuget/v/Apache.Iggy)](https://www.nuget.org/packages/Apache.Iggy)

## Overview

The Apache Iggy C# SDK provides a comprehensive client library for interacting with Iggy message streaming servers. It
offers a modern, async-first API with support for multiple transport protocols and comprehensive message streaming
capabilities.

## Getting Started

### Installation

Install the NuGet package:

```bash
dotnet add package Apache.Iggy --version 0.9.0
```

The package installation and API examples target server/SDK 0.9.0. For source builds, use the server and SDK
from the same checkout. The SDK targets .NET 8 and .NET 10. Repository examples require .NET 10.
`0.9.0` includes the independent message and consumer-offset durability options.

This checkout uses binary protocol 0.12.5. Servers and applicable SDKs must deploy together. Mixed versions and rolling upgrades are unsupported. This checkout refuses incompatible data directories without modification. `--fresh` deletes existing data in the configured directory. See the [server recovery guide](../../core/server/README.md#upgrade-recovery).

Register creates a shared logical session. Other TCP connections authenticate with BindSession (15), using the parent's identity and proof. A disconnect removes its binding without ending the session. Logout or committed expiry ends it. A new session must not replay an unresolved mutation from the old one.

The client uses `GetPartitionEpochRoute` (command 110) when it negotiates epoch routing. With protocol 0.12.3, it uses `GetPartitionRoute` (command 105) for static routes. Commands 14, 103, 104 and 123 are retired.

Ordinary SDK sends and explicit offset mutations support the configured durability, including the Replicated default. Crash-safe send retries require Persisted message durability. Crash-safe explicit offset retries require Persisted offset durability and Quorum acknowledgement. Weaker policies can lose data and receipts on a crash. HTTP NoAck's 202 confirms dispatch, not partition admission or commit, and supplies no recoverable caller receipt.

### Supported Protocols

The SDK supports two transport protocols:

- **TCP** - Binary protocol for optimal performance and lower latency (recommended)
- **HTTP** - RESTful JSON API for stateless operations

Over TCP the SDK speaks the VSR consensus framing, which is the only wire protocol the server accepts.

See [Viewstamped Replication (VSR)](#viewstamped-replication-vsr) for what that means for the client API.

### Creating a Client

The SDK is built around the `IIggyClient` interface. The API fragments below reuse this client and
these imports. Create the named resources before read, update, delete, send, or poll operations:

```c#
using System.Buffers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Apache.Iggy;
using Apache.Iggy.Configuration;
using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Contracts.Auth;
using Apache.Iggy.Encryption;
using Apache.Iggy.Enums;
using Apache.Iggy.Factory;
using Apache.Iggy.Headers;
using Apache.Iggy.IggyClient;
using Apache.Iggy.Kinds;
using Apache.Iggy.Messages;
using Apache.Iggy.Publishers;
using Microsoft.Extensions.Logging;
using Partitioning = Apache.Iggy.Kinds.Partitioning;


using var client = IggyClientFactory.CreateClient(new IggyClientConfigurator
{
    BaseAddress = "127.0.0.1:8090",
    Protocol = Protocol.Tcp
});

await client.ConnectAsync();
await client.LoginUserAsync("iggy", "iggy");
```

Optionally, you can provide an `ILoggerFactory` for diagnostics and debugging (defaults to
`NullLoggerFactory.Instance`). Add `Microsoft.Extensions.Logging.Console` to use `AddConsole`:

```c#
using var loggerFactory = LoggerFactory.Create(builder =>
{
    builder
        .AddFilter("Apache.Iggy", LogLevel.Information)
        .AddConsole();
});

using var client = IggyClientFactory.CreateClient(new IggyClientConfigurator
{
    BaseAddress = "127.0.0.1:8090",
    Protocol = Protocol.Tcp,
    LoggerFactory = loggerFactory
});

await client.ConnectAsync();
```

### Configuration

The `IggyClientConfigurator` provides comprehensive configuration options:

```c#
using var client = IggyClientFactory.CreateClient(new IggyClientConfigurator
{
    BaseAddress = "127.0.0.1:8090",
    Protocol = Protocol.Tcp,

    // Socket buffer sizes in bytes (optional, null = OS default)
    ReceiveBufferSize = null,
    SendBufferSize = null,

    // Idle ping keeping the session alive under server-side heartbeat verification (TCP only).
    // Default 5 seconds, must be between 1 millisecond and about 49 days. Init-only.
    HeartbeatInterval = TimeSpan.FromSeconds(5),

    // Automatic reconnection with exponential backoff (enabled by default, infinite retries)
    ReconnectionSettings = new ReconnectionSettings
    {
        Enabled = true,
        MaxRetries = 0,              // 0 = infinite retries
        InitialDelay = TimeSpan.FromSeconds(5),
        MaxDelay = TimeSpan.FromSeconds(30),
        WaitAfterReconnect = TimeSpan.FromSeconds(1),
        UseExponentialBackoff = true,
        BackoffMultiplier = 2.0
    },

    // Auto-login after connection. Reconnect first binds the retained session; configured or
    // remembered LoginUserAsync credentials allow a fresh login after that session ends
    AutoLoginSettings = AutoLoginSettings.For("iggy", "iggy"),
    // or AutoLoginSettings.ForPersonalAccessToken("your_token")

    // Optional: logging
    LoggerFactory = loggerFactory
});

await client.ConnectAsync();
```

TCP applies the connection, heartbeat, TLS, and auto-login settings. HTTP `ConnectAsync` does no
network work and requires explicit login. For TLS configuration, see the [TcpTls example](../../examples/csharp/README.md#tcptls).

A public TCP sign-in uses the supplied credentials and supersedes any automatic sign-in in progress.
If that call fails, including validation, cancellation, timeout, or discovery after registration,
the tentative session is discarded and automatic sign-in stays disabled until another explicit
sign-in succeeds. Logout also withdraws configured auto-login. Calls that had not been sent under
the previous caller session fail as unauthenticated. Possibly applied writes retain their uncertainty.
An automatic sign-in rejected with an older password snapshot retries a newer password committed
by the same caller session.

`DisconnectAsync` closes the TCP connection without a sign-out, as a lost network does. The client also
drops its session, and the server keeps that session until it expires. The client forgets each write
whose outcome is unknown. Then `ResolveOperationAsync` of such a write throws
`VsrOperationNotRetainedException`, so resolve or abandon those writes before the disconnect. A
committing read in flight ends with an unknown outcome and keeps its partition blocked until
`AbandonOperationAsync`. `ConnectAsync` opens the client again. With credentials from its last sign-in
or from `AutoLoginSettings`, `ConnectAsync` also signs in. A sign-in after that signs out of that
session and opens another one. So call `LoginUserAsync` after `ConnectAsync` only for a client without
credentials, as after `LogoutUserAsync`. Over HTTP, `DisconnectAsync` does nothing.

### Connection String

A TCP client can also be created from the connection string format shared with the other SDKs. The
credentials become the auto-login settings, so the client signs in on `ConnectAsync`:

```c#
using var client = IggyClientFactory.CreateClient("iggy://iggy:iggy@127.0.0.1:8090");
await client.ConnectAsync();

// A personal access token instead of a username and password, plus options
using var tokenClient = IggyClientFactory.CreateClient(
    "iggy+tcp://iggypat-your-token@127.0.0.1:8090?heartbeat_interval=10s&reconnection_max_retries=5");

// Parse into a configurator to adjust the remaining settings
var config = IggyClientConfigurator.FromConnectionString("iggy://iggy:iggy@127.0.0.1:8090");
config.LoggerFactory = loggerFactory;
```

| Option                     | Default     | Description                                                                    |
|----------------------------|-------------|--------------------------------------------------------------------------------|
| `tls`                      | `false`     | `true` or `false`                                                              |
| `tls_domain`               | server host | Server name for the TLS handshake, used for every node the client dials        |
| `tls_ca_file`              | empty       | CA certificate path, read when connecting, required with `tls=true`            |
| `tls_validate_certificate` | `true`      | Only `true` with `tls=true`. The client always validates the certificate       |
| `reconnection_max_retries` | `unlimited` | Count or `unlimited`. `0` turns reconnection off, also after a lost connection |
| `reconnection_retries`     | -           | Deprecated alias of `reconnection_max_retries`. The last of the two wins       |
| `reconnection_interval`    | `1s`        | Fixed delay between attempts and before the first redial, at least `1ms`       |
| `heartbeat_interval`       | `5s`        | Between `1ms` and about 49 days                                                |
| `reestablish_after`        | -           | Validated, then ignored. `reconnection_interval` paces the first redial        |
| `nodelay`                  | -           | Validated, then ignored. The client always disables Nagle                      |

`reestablish_after` and `nodelay` are accepted so that strings shared with other SDKs keep parsing, but
they change nothing. The client has no `reestablish_after` window after a lost connection, and it always opens
sockets with `NoDelay`, so `nodelay=false` does not turn Nagle back on even though the Rust and Node.js SDKs leave
Nagle on by default.

`reconnection_max_retries=0` differs from the Rust SDK. After a lost connection, Rust still makes one reconnect
attempt, but this client fails the request at once. It also differs from `ReconnectionSettings.MaxRetries`,
where `0` means unlimited, so the parser maps `reconnection_max_retries=0` to `Enabled = false` instead.

The client has no setting to skip the certificate check, so `tls_validate_certificate=false` with `tls=true`
throws `FormatException` instead of connecting with validation still on. Without `tls=true` the option has no
effect, as in the Rust SDK.

Reconnection uses no exponential backoff, and after each reconnect the client waits
`ReconnectionSettings.WaitAfterReconnect` (1 second by default). Credentials are taken literally: they are
not percent-decoded and must not contain `@` or `:`. Bracketed IPv6 hosts such as
`iggy://iggy:iggy@[::1]:8090` are accepted. Durations look like `500ms`, `5s` or `1m30s`. Only `iggy://` and
`iggy+tcp://` are supported. A malformed string throws `FormatException`, whose message never
contains the connection string.

## Viewstamped Replication (VSR)

Over TCP every request is wrapped in a 256-byte consensus header, the client registers a consensus session at
login, and replicated writes complete after the required quorum acknowledges them.
`Durability.Persisted` additionally waits for persistence on that quorum. Explicit offset stores have
an independent `ConsumerOffsetDurability` policy. A NoAck success is a weak acknowledgement and does not prove commit.
Uncertain replicated operations can be resolved through the recovery methods below.

```c#
using var client = IggyClientFactory.CreateClient(new IggyClientConfigurator
{
    BaseAddress = "127.0.0.1:8090",
    Protocol = Protocol.Tcp,

    // Upper bound on a reply frame the server announces, 64 MiB by default.
    MaxResponseFrameSize = 64 * 1024 * 1024,
    MaxPendingOperations = 256,
    MaxPendingOperationBytes = 64L * 1024 * 1024,

    AutoLoginSettings = AutoLoginSettings.For("iggy", "iggy")
});

await client.ConnectAsync();
```

### What changes under VSR

- **Login registers a shared session in this checkout.** `LoginUserAsync` / `LoginWithPersonalAccessTokenAsync`
  authenticate Register. Auxiliary and reconnected transports bind the retained identity and proof without another Register.
  Disconnecting removes only that binding. Logout, committed lease expiry, a user delete or deactivation, a password
  change from another session, or a delete of the token the session was opened with ends the session.
  A `StaleClient` eviction also removes only the binding of that link. The reconnect binds the same session
  again, so its consumer-group memberships stay.
  A committed `StaleClient` result means that the server ended the session, for example because the user was
  deleted or deactivated. The client drops that session, and with reconnection enabled it signs in with configured
  or remembered credentials. A `StaleClient` refusal before commit means only that the server detached the link
  that carried it from the session. A live session also gets this refusal after a replica replaced its client
  table. The client closes that link and binds the session again on a new link. If the session ended, that bind
  fails with `Unauthenticated` and the client signs in again. Otherwise the session, its retained operations and
  its consumer-group memberships stay.
  With server 0.10.1-edge.2, a password change keeps only the binary session that submitted it. A valid PAT can open a new session after a password change. Deleting or expiring it ends access for sessions opened with it.
  A terminal BindSession refusal (`Unauthenticated` or `StaleClient`) permits a fresh login. On a transient refusal,
  the client retries the bind on the same connection until the request deadline. An unresolved mutation
  cannot be replayed under a fresh session. The older 0.9.0 connection-lifetime rule does not apply to this checkout.
- **Replica links are independent.** The client proactively opens one shared session link per roster replica.
  Calls use the advertised metadata or partition primary. Replies are matched by request id, so concurrent
  reads and different partition groups can progress independently. Cancelling one call preserves other calls.
  With a one-node roster, the client uses `BaseAddress` instead of the address that the node advertises, so a
  port mapping or a port-forward works.
- **The client picks partitions.** Balanced and message-key partitioning are resolved
  client-side (xxHash32 matches Rust for identical encoded key bytes and partition counts), and consumer-group polls round-robin
  over the partitions the coordinator assigned to this client.
- **Consumer groups are assignment-based.** `JoinConsumerGroupAsync` makes this client a member. The assignment
  is synced on demand and refreshed on every `PingAsync`. Partition counts are cached for 30 seconds, so a topic
  another client widens is picked up without waiting for a ping.
- **Credentials are bounds-checked locally.** A username outside 3-50 bytes, a password outside 3-100 bytes or a
  personal access token outside 1-255 bytes is rejected before the register body is framed.
- **`PingAsync` costs more than a ping.** Besides the ping it re-syncs the assignment of every consumer group
  this client has joined, so it makes one extra round trip per joined group. The TCP client pings on its own
  every `HeartbeatInterval` (5 seconds by default) while connected, so an idle session survives the server's
  heartbeat verification and assignments stay fresh. A lost session is repaired by the regular reconnect and
  auto login.

### Retries and failed requests

HTTP retries a 429, a 503 (including `relay_refused`) and a 507 with error 4109. It waits for the `Retry-After` delay or 50 ms when the header is absent. Error 4109 means the primary refused the send before committing it because of the free-space reserve. With `geo` and `[geo] recover_unproven`, origin recovery can still recover both the original batch and its resend from object storage.

A 507 without error 4109 can come from a proxy after a commit. The SDK reports an unknown outcome for that reply and for other 5xx errors except 503.

An HTTP message send has a 30-second deadline that includes partition discovery and retries. Canceling before dispatch or while waiting to retry a refusal raises `OperationCanceledException`.

Once an HTTP send, offset store or offset delete is in flight, a cancellation, timeout or lost reply can leave the outcome unknown. The SDK throws `VsrRequestOutcomeUnknownException` in that case, including for a 502, a 504 or an unreadable send confirmation. Check the stored state before you send again. A new request can duplicate a committed write.

Retained-operation recovery applies to TCP.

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

Within one call deadline, the SDK retries an unresolved replicated mutation using its original session,
request id, context, and frozen frame. Metadata mutations share one lane. Partition mutations share a lane
by incarnation and partition id, including requests using different names for the same partition.

- `IggyInvalidStatusCodeException` carries the server status. `FromServer` distinguishes a server verdict
  from a local error, and `Committed` identifies a proved committed result.
- `VsrRequestOutcomeUnknownException.OperationId` identifies a retained replicated mutation after its call
  ends without proof. Its lane stays blocked. `VsrLaneBlockedException.OperationId` identifies the operation
  blocking a subsequent mutation in the same lane. Independent groups and pure reads can continue. Its
  `StatusCode` is the local status 14007.
  For a blocked fetch target, its optional `PartitionId` identifies the partition needing repair.
- `ResolveOperationAsync(operationId, timeout, token)` replays that frozen operation. A proved success or
  business rejection releases the lane. A rejection throws its original status. Further uncertainty retains it.
  The client keeps the proved outcomes of its last `MaxPendingOperations` replays, also across a session
  reset. A later resolve of the same operation returns the same outcome without a request.
- `AbandonOperationAsync(operationId)` releases local ownership without determining the outcome. It does
  not undo a committed operation. The operation stops counting against `MaxPendingOperations` at once.
  A `ResolveOperationAsync` that is still running is not canceled and keeps the lane until it ends, so later
  mutations of the lane still wait behind its replay.
  `VsrOperationNotRetainedException` means that no replay proved the outcome
  before a session reset, such as logout, `DisconnectAsync` or session replacement, or an abandon. A proved
  outcome that aged out also causes it. It never proves non-commit and never authorizes an automatic fresh resend.

Auto-commit and `Next` polls, offset stores and offset deletes also share a progress lane per partition. Stores
and deletes hold both lanes of their partition, and sends hold only the partition lane, so a poll that waits on the
server never delays a send.

`Next` polls (100/106) that store nothing hold the progress lane only while they run, and are not retained or
replayed after uncertainty. Their unknown-outcome error has no operation id. Behind a retained offset store or
delete these polls throw `VsrLaneBlockedException`, and a retained send does not block them. A poll that commits
(`CommitPolicy.OnRead` or auto commit) and whose outcome is unknown throws `VsrFetchProgressUncertainException`
(local status 14010) with its operation id, also when its link drops while it waits. Its partition then refuses
every poll that moves the consumer and every offset store or delete of this client with
`VsrPartitionLaneBlockedException` (local status 14009), also after a reconnect or a new sign-in, until
`AbandonOperationAsync` with that operation id. The server may still store the offset of the abandoned poll.

The `PartitionReader` and `IggyConsumer` read several partitions of one primary in one internal request. When the
reply of such a read that commits is lost, the client throws `VsrFetchProgressUncertainException` (local status
14010) inside the reader and blocks those partitions (`VsrPartitionLaneBlockedException`, local status 14009).
The reader abandons its own lost read, waits its retry interval and reads `Next` again: the server refuses a late
commit of the old read once the stored offset moved, and a read that finds messages stored by the lost read reads
them again by offset without a commit, up to the end that the server stored. A read that starts past its position
while no read was lost, because the application or another session stored that offset, delivers from there. If the
partition moves to another member before the reader reads a lost range again, the reader reports that range. If the
server deleted part of a lost range, for example after retention, the reader reports that part and delivers the
messages after it. `ReadException.Lost` is an `OffsetRange` with the first offset and a nullable last offset
(null when the partition stopped or moved before the end of the lost read was known).

Background `IggyPublisher` sends report unknown outcomes through the message-batch-failed event. Direct sends throw
them to the caller.

A background
`IggyPublisher` send resolves only a blocking batch of its own. Both continue after a proved commit or committed
rejection. The client keeps that outcome for the caller that received the operation id, such as the receiver of
the message-batch-failed event. That caller reads it with `ResolveOperationAsync`.

`MaxPendingOperations` and `MaxPendingOperationBytes` bound active plus retained mutation frames across the
client, defaulting to 256 operations and 64 MiB. Admission waits within the call deadline before allocating an
id or frozen frame. A replay shares its reservation. Outstanding writers keep bytes charged until released.
Both limits must be positive. The byte limit includes the 256-byte header and the mutation body.
Smaller positive limits are valid but reject mutations that cannot fit. Reads and login remain available.
Reads and control requests have a separate per-link limit of 256 pending calls and a 32-frame write queue.
Their bodies, including unknown raw non-replicated commands, are outside the mutation byte budget.

Partition primaries are spread over the replicas, so many of them are metadata backups. A backup applies metadata
commits after the metadata primary, so it can miss a stream, topic or partition that the metadata primary already
created. A replica can answer a route lookup, a send, a poll or an offset request with "not found". The status is
1009, 1010, 2010, 2011 or 3007. If that replica is not the metadata primary, the call looks up the route again and
retries. If the 30-second call deadline ends first, the call fails with `IggyInvalidStatusCodeException` and
status 58. A mutation with an unknown earlier outcome ends with `VsrRequestOutcomeUnknownException` instead.

When a route lookup or metadata read returns a missing stream, topic or partition, the TCP client asks the answering node which replica leads. If the node names itself, the client consults one other ready link when available. It keeps the roster with the higher metadata commit and accepts the latest reply at an equal commit. A miss from the selected primary is final. A miss from a backup triggers another attempt. The client remembers the decision for each answering link during the call.

`SendBinaryRequestToReplicaAsync(code, payload, replicaId)` sends a raw command to one node of a cluster, named by the replica id that cluster metadata returns.

Each node answers non-replicated commands such as `GetStats` from its own state, so this reads the state of that node. Replicated commands, polls, consumer-offset reads and session-control codes fail with status 3 before anything is sent. An id that cluster metadata does not name fails with status 6. An unreachable node is retried until the request timeout, and a `NotPrimary` (89) reply is returned rather than sent to another node.

The deferred poll (106), deferred cancel (108) and fetch (109) codes fail with status 3 in `SendBinaryRequestAsync` and `SendBinaryRequestToReplicaAsync`. Use `PollMessagesAsync` with `PollOptions` or a `PartitionReader` instead.

### Limitations

- TCP uses VSR framing. HTTP uses the separate REST API. Join/leave, `GetMeAsync`, segment deletion,
  and raw binary requests, also to a chosen replica, are TCP-only and throw `FeatureUnavailableException` on HTTP.
- `StoreOffsetAsync` / `DeleteOffsetAsync` need an explicit partition id under VSR: the broker does not
  resolve a `null` partition for a consumer-offset request, so passing one throws client-side.
- Polling a missing topic throws `IggyInvalidStatusCodeException`. An existing topic with no available
  messages returns an empty poll.

### Behaviour changes for existing clients

- `IIggyPublisher.FlushUnsavedBufferAsync` was removed. Set `TopicOptions.Durability` to
  `Durability.Persisted` when creating a topic to wait for message persistence.
- `IggyConsumerConfig.PollingIntervalMs` and `IggyConsumerBuilder.WithPollingInterval` were removed. The
  consumer does not sleep after an empty poll. It waits on the server instead, up to `PollOptions.MaxWait`.
- `IggyConsumer` runs on a `PartitionReader`. `IggyConsumerConfig.PollOptions` is a `PollOptions` whose
  `CommitPolicy` replaces `AutoCommit` and `AutoCommitMode` (`AutoCommitMode.Auto` is `CommitPolicy.OnRead`,
  `AfterReceive` is `CommitPolicy.Auto` with `CommitAfter.Processing`, `Disabled` is `CommitPolicy.Manual`).
  `PollOptions.Count` replaces `BatchSize`, `Partitions` replaces `PartitionId`, and `JoinConsumerGroup` is
  gone because a group consumer always joins. The consumer's `StoreOffsetAsync` and `DeleteOffsetAsync` gave way
  to `CommitAsync(Checkpoint)`. A standalone consumer needs its partitions.
- `IIggyConsumer` has `PollMessagesAsync` and `PollMessagesRentedAsync` overloads that take a required partition
  and `PollOptions`. Their default implementations throw `FeatureUnavailableException`. `IIggyOffset` has
  `StoreConsumerPositionAsync` and `DeleteConsumerPositionAsync`, which take a `Checkpoint`.
- `MaxResponseFrameSize` bounds the reply frames the **VSR** reader accepts. A reply larger than the 64 MiB
  default is refused and the connection is dropped, so raise it if a single response legitimately exceeds that
  - a large `GetSnapshotAsync` is the usual case. A read returns its first message even above its byte limit,
  and the default holds the largest message with its headers, so do not set it below 64,156,564 bytes.
- Clients built with `IggyConsumerBuilder` / `IggyPublisherBuilder` now auto-login with the credentials passed
  to `WithConnection`. Before, a builder-created client came back from a
  reconnect unauthenticated. Now the credentials are held for the lifetime of the connection and replayed.
- The TCP client pings each ready replica every `HeartbeatInterval` (5 seconds) and closes a silent idle link after two consecutive timed-out pings with no reply bytes received. Each replica reconnects independently, with at most four concurrent dials, a two-second dial and TLS deadline, and jittered backoff capped at ten seconds.
- `MaxRetries` bounds direct `ConnectAsync` retries and one burst of consecutive retries per replica link and per session recovery pass, and zero allows unlimited retries. Between failed sweeps (when `MaxRetries` is 0) and between failed bursts (when `MaxRetries > 0`), session recovery releases the connect gate so a manual reconnect can intervene.
- While the client is signed in, each heartbeat restarts a replica link that used up its burst, with a fresh budget, so the client recovers from a longer outage without an application call. Logout and `Dispose` stop the restarts. Invalid local CA configuration and rejected credentials stop recovery and surface as errors. Canceling a request leaves reconnection active. Each request has its own replay deadline.
- `IIggyClient.State` exposes the current `ConnectionState` with a default implementation returning `Authenticated` (custom `IIggyClient` implementations keep compiling and can override `State` to report disconnects; HTTP always reports `Authenticated`).
- On TCP, `LoginUserAsync` and `LoginWithPersonalAccessTokenAsync` require a successful `ConnectAsync` and throw `NotConnectedException` after a disconnect. HTTP accepts either login directly.
- Over HTTP, message sends, offset stores and offset deletes now throw `VsrRequestOutcomeUnknownException` on HTTP 500/502/504, caller cancellation while in flight, or a malformed 2xx response. Pre-send HTTP failures (connection, DNS, TLS, proxy tunnel) still surface as `HttpRequestException`. An HTTP send whose 30-second deadline expires before dispatch throws the last refusal or status 58. Over TCP, partition offset writes run in sequence per partition.
- `OffsetRange.Last` is now `ulong?` (`null` when the end of a lost read is unknown).
- `PartitionReader.CommitAsync` throws `ObjectDisposedException` on a closed reader (after validating foreign checkpoints and `OnRead`).
- Calling `IggyConsumer.ShutdownAsync` from the active `ConsumeAsync` handler (including a task started by that handler, because the tracking `AsyncLocal` flows into `Task.Run`) now returns immediately and defers closing the reader and storing final offsets until the handler returns. Keep any `CancellationTokenSource` passed to `ShutdownAsync` alive until `ConsumeAsync` completes the deferred close.
- `IggyConsumerBuilder` requires `ConsumerGroupName` for a numeric consumer group ID regardless of `CreateConsumerGroupIfNotExists` (the consumer joins by group name, not by the numeric ID).
- With `EnableRetry` set, `IggyPublisher` and `IggyPublisherBuilder` validate retry delays, attempt counts and a non-negative `RetryBackoffMultiplier`.
- A failed handler in `IggyConsumer.ConsumeAsync` rewinds the batch cursor so the next `ConsumeAsync` delivers that message again under `CommitAfter.Processing`, `CommitAfter.Marked` and `CommitPolicy.Manual` (under `CommitAfter.Delivery`, the message is already counted before the handler runs).
- Reconnecting signs in with the last successful username/password or PAT login, or with the configured auto-login credentials if the caller never signed in. Without either, reconnecting cannot restore the authenticated session. A committed password change or rename of the signed-in user updates these credentials. This includes a change that `ResolveOperationAsync` proves. A committed rejection leaves them unchanged.
- `AutoLoginSettings` properties are now `init`-only, as is `IggyClientConfigurator.HeartbeatInterval`. Build
  them with an object initializer or the `AutoLoginSettings.For` / `AutoLoginSettings.ForPersonalAccessToken`
  factories instead of assigning after construction.
- `IggyConsumerBuilder` / `IggyPublisherBuilder` accept a personal access token through the
  `WithConnection(protocol, address, personalAccessToken, ...)` overload, as an alternative to a username and
  password.
- The SDK now ships a dependency on `System.IO.Hashing`, used for the client-side message-key partitioner.
- TCP sockets use `NoDelay` to avoid delaying trailing request segments behind acknowledgements.

## Authentication

### User Login

Use the credentials configured for the server. The setup below initializes a new server with `iggy` / `iggy`:

```c#
var response = await client.LoginUserAsync("iggy", "iggy");
```

### Creating Users

Create new users with customizable permissions:

```c#
var permissions = new Permissions
{
    Global = new GlobalPermissions
    {
        ManageServers = true,
        ManageUsers = true,
        ManageStreams = true,
        ManageTopics = true,
        PollMessages = true,
        ReadServers = true,
        ReadStreams = true,
        ReadTopics = true,
        ReadUsers = true,
        SendMessages = true
    }
};

await client.CreateUserAsync("test_user", "secure_password", UserStatus.Active, permissions);

// Login with the new user
var loginResponse = await client.LoginUserAsync("test_user", "secure_password");
```

### Personal Access Tokens

Create and use Personal Access Tokens (PAT) for programmatic access:

```c#
// Create a PAT
var patResponse = await client.CreatePersonalAccessTokenAsync("api-token", TimeSpan.FromHours(1));

// Login with PAT
await client.LoginWithPersonalAccessTokenAsync(patResponse!.Token);
```

## Streams and Topics

### Creating Streams

```c#
await client.CreateStreamAsync("my-stream");
```

A stream can carry its own data encryption key, exactly 32 random bytes. The key travels inside the create request, so use TLS when the network is not trusted. The server stores it wrapped under its own key and never returns it: reads report only where the key came from and its fingerprints. When the server has encryption enabled and no key is given, it generates one for the stream. The key cannot change after creation.

```c#
var key = RandomNumberGenerator.GetBytes(EncryptionKeys.KEY_LENGTH);
var stream = await client.CreateStreamAsync("payments", new StreamOptions { EncryptionKey = key });

Console.WriteLine(stream?.EncryptionKeySource);      // Stream
Console.WriteLine(stream?.EncryptionKeyFingerprint); // equals EncryptionKeys.Fingerprint(key)
```

You can reference streams by either numeric ID or name:

```c#
var streamById = Identifier.Numeric(0);
var streamByName = Identifier.String("my-stream");
```

### Creating Topics

Every stream contains topics for organizing messages. Settings a topic takes at creation go in `TopicOptions`, and every one left null keeps the server default:

```c#
var streamId = Identifier.String("my-stream");

await client.CreateTopicAsync(
    streamId,
    name: "my-topic",
    partitionsCount: 3,
    options: new TopicOptions
    {
        CompressionAlgorithm = CompressionAlgorithm.None,
        MessageExpiry = TimeSpan.MaxValue,  // never expire
        MaxTopicSize = 1024 * 1024 * 1024   // 1 GiB
    }
);
```

### Updating Streams, Topics and Users

An update names only what changes. Every property left null keeps the stored value, and `Reset` returns a key to its default:

```c#
await client.UpdateStreamAsync(streamId, new StreamUpdate { Name = "my-stream-v2" });

await client.UpdateTopicAsync(streamId, Identifier.String("my-topic"), new TopicUpdate
{
    MessageExpiry = TimeSpan.FromDays(7),
    Reset = new HashSet<TopicOptionKey> { TopicOptionKey.MaxTopicSize }
});

await client.UpdateUserAsync(Identifier.String("alice"), new UserUpdate { Status = UserStatus.Inactive });
```

Settings fixed at creation, such as compression, cannot be updated. `DescribeOptionsAsync(OptionsScope.Topic)` lists every key the server knows with its kind and whether it can be updated or reset. For a key newer than this SDK, set it through `Options` and reset it through `RawReset`, and the server decides whether the change is allowed.

A geo topic also takes six durations: `FreshUploadInterval`, `ConsumerOffsetUploadInterval`,
`PositionsPublishInterval`, `TombstoneGrace`, `PositionsResumeTimeout` and
`LongTermRewriteMaxInterval`. Each one overrides the server setting of the same name on every node.
Zero is a value for them, so the SDK sends it. On a geo topic, an update can set them and the two
read cache settings below, and nothing else. An update cannot reset them. The server refuses them on a
normal topic. When the topic does not set a duration, its property on `TopicResponse` is null.

Any topic can also take two byte sizes for the reads that fetch from the object store.
`ReadCacheSize` is the memory each node keeps for what those reads fetch, divided between the
topic's partitions, and zero keeps nothing. `ReadAhead` is the most that readahead fetches in front
of a sequential reader, and zero turns readahead off. Zero is a value for them, so the SDK sends it.
When the topic does not set one, each node applies its `[tiered_storage]` setting of the same name,
and its property on `TopicResponse` is null. An update can change them on any topic, geo included,
but cannot reset them.

Note: Stream and topic names use hyphens instead of spaces. Iggy automatically replaces spaces with hyphens.

## Publishing Messages

### Sending Messages

Send messages using the publisher interface:

```c#
var streamId = Identifier.String("my-stream");
var topicId = Identifier.String("my-topic");

var messages = new List<Message>
{
    new(Guid.NewGuid(), "Hello, Iggy!"u8.ToArray()),
    new(1, "Another message"u8.ToArray())
};

await client.SendMessagesAsync(
    streamId,
    topicId,
    Partitioning.None(),  // balanced partitioning
    messages
);
```

### Partitioning Strategies

Control which partition receives each message:

```c#
// Balanced partitioning (default)
Partitioning.None();

// Send to specific partition
Partitioning.PartitionId(1);

// Key-based partitioning (string)
Partitioning.EntityIdString("user-123");

// Key-based partitioning (integer)
Partitioning.EntityIdInt(12345);

// Key-based partitioning (GUID)
Partitioning.EntityIdGuid(Guid.NewGuid());
```

### User-Defined Headers

Add custom headers to messages with typed values:

```c#
var headers = new Dictionary<HeaderKey, HeaderValue>
{
    { HeaderKey.FromString("correlation_id"), HeaderValue.FromString("req-123") },
    { HeaderKey.FromString("priority"), HeaderValue.FromInt32(1) },
    { HeaderKey.FromString("timeout"), HeaderValue.FromInt64(5000) },
    { HeaderKey.FromString("confidence"), HeaderValue.FromFloat(0.95f) },
    { HeaderKey.FromString("is_urgent"), HeaderValue.FromBool(true) },
    { HeaderKey.FromString("request_id"), HeaderValue.FromGuid(Guid.NewGuid()) }
};

var messages = new List<Message>
{
    new(Guid.NewGuid(), "Message with headers"u8.ToArray(), headers)
};

await client.SendMessagesAsync(
    streamId,
    topicId,
    Partitioning.PartitionId(1),
    messages
);
```

### Message durability

There is no on-demand flush command. Set `TopicOptions.Durability = Durability.Persisted` when creating
a topic to wait for message persistence on the required quorum. `ConsumerOffsetDurability` controls
explicit offset-store completion independently. Flush thresholds alone do not provide that guarantee.

## Consumer Groups

### Creating Consumer Groups

Coordinate message consumption across multiple consumers:

```c#
var groupResponse = await client.CreateConsumerGroupAsync(
    Identifier.String("my-stream"),
    Identifier.String("my-topic"),
    "my-consumer-group"
);
```

### Joining and Leaving Groups

**Note:** Join/Leave operations are only supported on TCP protocol and will throw `FeatureUnavailableException` on HTTP.

```c#
// Join a consumer group
await client.JoinConsumerGroupAsync(
    Identifier.String("my-stream"),
    Identifier.String("my-topic"),
    Identifier.String("my-consumer-group")
);

// Leave a consumer group
await client.LeaveConsumerGroupAsync(
    Identifier.String("my-stream"),
    Identifier.String("my-topic"),
    Identifier.String("my-consumer-group")
);
```

## Consuming Messages

### Fetching Messages

Fetch a batch of messages:

```c#
var polledMessages = await client.PollMessagesAsync(new MessageFetchRequest
{
    StreamId = streamId,
    TopicId = topicId,
    Consumer = Consumer.New(1), // or Consumer.Group("my-consumer-group") for consumer group
    Count = 10,
    PartitionId = 0, // optional, null for consumer group
    PollingStrategy = PollingStrategy.Next(),
    AutoCommit = true
});

foreach (var message in polledMessages.Messages)
{
    Console.WriteLine($"Message: {Encoding.UTF8.GetString(message.Payload)}");
}
```

With `AutoCommit = true`, the server advances/submits the offset before application processing.
The poll reply does not wait for durable completion of that store. Use explicit offset stores after
processing when that distinction matters.

### Polling Strategies

Control where message consumption starts:

```c#
// Start from a specific offset
PollingStrategy.Offset(1000);

// Start from a specific timestamp (microseconds since epoch)
PollingStrategy.Timestamp(1699564800000000);

// Start from the first message
PollingStrategy.First();

// Start from the last message
PollingStrategy.Last();

// Start from the next unread message
PollingStrategy.Next();
```

### Polling One Partition

`PollMessagesAsync` with `PollOptions` reads one batch of one partition. It waits on the server until `MinCount`
messages are ready, the reply reaches `MaxBytes`, or `MaxWait` ends, and returns the messages that are ready,
which can be none:

```c#
var options = new PollOptions { Count = 100, MaxWait = TimeSpan.FromSeconds(5) };
var polled = await client.PollMessagesAsync(streamId, topicId, 0, Consumer.New(1), PollingStrategy.Next(), options);

foreach (var message in polled.Messages)
{
    Console.WriteLine(Encoding.UTF8.GetString(message.Payload));
}

if (polled.Checkpoint is { } checkpoint)
{
    await client.StoreConsumerPositionAsync(Consumer.New(1), streamId, topicId, checkpoint);
}

var next = await client.PollMessagesAsync(streamId, topicId, 0, Consumer.New(1), polled.Continuation, options);
```

| Option     | Default  | Rule                                                                               |
| ---------- | -------- | ---------------------------------------------------------------------------------- |
| `Count`    | `1000`   | Most messages of one batch                                                         |
| `MaxWait`  | `0`      | 0 to 600 seconds. Zero replies at once. The call ends at `MaxWait` plus 10 seconds |
| `MinCount` | `1`      | 1 to `Count`, else status 4009                                                     |
| `MaxBytes` | `1 MiB`  | At least 344 bytes, else status 80                                                 |
| `Commit`   | `Manual` | Who stores the offset, see below                                                   |

- `CommitPolicy.Manual` stores nothing. Commit `PolledMessages.Checkpoint`, or `CheckpointAt(index)` for a part
  of the batch, with `StoreConsumerPositionAsync`. A checkpoint keeps the partition history that delivered it,
  so a commit after the partition was deleted and recreated fails with status 87.
- Over TCP, the server refuses a context of incarnation 0 with status 87, because it names no partition history.
  A poll, an offset store or delete, and a fetch target with such a context take the incarnation of the partition
  route once. A fully zero context carries nothing and takes the whole context of the route. Any other context
  keeps its owner generation and metadata op.
- Over HTTP, no route gives an incarnation. A fully zero context counts as no context. Any other context goes as
  it is, so the server refuses a context of incarnation 0 with status 87.
- `CommitPolicy.OnRead` makes the server store the offset of the last message of the read, as part of the read,
  in one round trip. While the primary stays up a message is delivered at most once. A failover before the store
  replicates can deliver the last batch again. A one-shot poll refuses `CommitPolicy.Auto` with status 2
  (`InvalidConfiguration`): it has nothing to count.
- `PolledMessages.Continuation` continues the partition after the batch, under its context. An empty batch keeps
  the start of its read, so `Next` stays `Next`. A poll of another partition refuses the continuation with
  status 3.
- A first message larger than `MaxBytes` comes alone in its read. A `Last` read of more than one message that
  starts with such a message fails with status 80 and stores nothing.
- A client keeps at most 64 polls parked on the server. A poll over the limit waits in the client for a free
  place, within its own request timeout.
- If you cancel a parked poll, the client sends a cancel on the same link. A poll that stores nothing ends with
  `OperationCanceledException`, or with `VsrRequestOutcomeUnknownException` for a `Next` poll. A poll that
  commits keeps its reply: the server answers it once, refused when the cancel won and nothing was stored, so
  the call ends with `OperationCanceledException`, or with the messages it stored before the cancel arrived,
  which the call returns.
- A parked poll that can move an offset holds the progress lane of its partition for up to `MaxWait`. The offset
  stores and deletes of the same client on that partition wait for it, and its sends do not.
- Over HTTP, a poll uses `.../messages/deferred`, and a poll that commits is a `POST`, which no client or proxy
  sends again. The server refuses a `GET` that asks for auto commit. The SDK `HttpClient` times out after 640
  seconds, above the longest request timeout. A committing poll whose outcome is unknown (a 5xx other than 503,
  a 4xx whose error does not prove that nothing was stored, a transport failure after the connect, or a cancel
  while it is on the wire) throws `VsrFetchProgressUncertainException`, and its partition refuses progress polls
  and offset stores or deletes with `VsrPartitionLaneBlockedException` until `AbandonOperationAsync`. The block
  covers calls that spell the stream and the topic the same way, and calls whose context names the same
  incarnation.

### Partition Reader

`PartitionReader` reads many partitions in batches and keeps the position of each. Over TCP it reads the
partitions of one primary in one request and finds a moved primary by itself. Over HTTP it reads each
partition with its own poll.

```c#
await using var reader = await client.Reader(streamId, topicId, Consumer.New(1))
    .WithPartitions(0, 1, 2)
    .WithOptions(new PollOptions { MaxWait = TimeSpan.FromSeconds(5) })
    .BuildAsync();

while (true)
{
    try
    {
        var batch = await reader.NextAsync();
        Process(batch);
        await reader.CommitAsync(batch.Checkpoint!);
    }
    catch (ReadException error) when (error.Skip is { } skip)
    {
        // A message that does not decode. The reader reads it again until a seek passes it.
        await reader.SeekAsync(error.PartitionId!.Value, skip);
    }
}
```

- A consumer group reads the assignment of its member: `client.Reader(streamId, topicId, Consumer.Group("g"))`
  joins the group, follows rebalances and leaves the group in `CloseAsync`. Over HTTP a group reader is not
  available. If the join has an unknown outcome, the reader abandons it in the client at once, and `BuildAsync`
  throws `VsrRequestOutcomeUnknownException`. So the next build can join. A join that landed keeps the member in
  the group until the session ends. The group can drop the member, for example after a delete and a new create
  of the group. Then the reader joins again after its retry interval and reports no error. A join that the
  server refuses gives a `ReadException` without a partition. While a later sync of the assignment fails or gets
  no reply, the reader reads on under its last assignment. After a new session or a lost membership, it starts no
  read until a refresh confirmed the assignment.
- `NextAsync` returns one batch of one partition, never empty. A canceled call leaves the batches in the
  reader. `ReadException` names the partition of an error, and the reader retries by itself. Status 87 stops a
  partition until `SeekAsync` when its position came from an earlier read, and so do status 80, status 96
  (`TieredReadFailed`) at the first one, and a refusal that six retries did not change. Such an error has `StopsPartition` set. `IsResumable` marks the ones that a
  seek to `PollingStrategy.Next()` resumes after the stored offset: status 87, status 96 and the six refusals. Status 5009
  (`ConsumerGroupPartitionNotOwned`) alone is not a leave, and it never stops a partition. The wait before the next
  read starts at the retry interval and doubles after each 5009 in a row, up to 32 times the interval. Each sixth
  5009 in a row gives one error without `StopsPartition`, the count starts again, and the partition reads on. A new
  session also starts the count and the wait again, and so does a group that no longer holds the member. The
  partition keeps its position and the state that the close
  needs, and the reader asks for the assignment again. Until the next reply of the partition, its reads and offset
  writes carry owner generation 0. The refusal of a read also loses the owner of its position and each owner that
  the partition showed before. A later read or offset write that names such an owner carries owner generation 0.
  Only an assignment without the partition drops that state.
- After a new session, the server installs the owner again with a new generation. Until a read of the new session
  shows that generation, the reader sends owner generation 0 with each read and offset write of a group. An offset
  write of a message from an earlier session also carries owner generation 0. Such a write carries the latest
  metadata op of the client, so the server takes it for the owner that the new session installed. A read keeps its
  metadata op.
- After status 5009, the reader checks the assignment and reads the partition without a commit to learn its current owner. It retries the write only if the partition still belongs to the same assignment and the reply names the same history. A transient refusal of the read triggers another lookup. If the partition leaves or the lookup fails, the original refusal stands.
- `CloseAsync` stops the owner lookups of pending application commits, background stores and seeks. With `CommitMode.Auto`, stores for one partition run in sequence. Close waits for a pending store before it writes a higher counted offset. The first call's token or a ten-second limit ends the owner lookups for the final writes. The reader still leaves the group. During an outage, each pending write can take one request timeout. Later calls share the result of the first close.
- For a message that does not decode, `ReadException` carries `Skip`, `Offset` and `Record`. `Record` is the
  record as the reply carried it, its 48-byte frame header, payload and user headers before decryption, so a
  message that does not decrypt can be kept or inspected. When the framing of the reply is malformed, `Offset`
  is null and `Record` holds the remaining reply bytes from where decoding stopped. Over HTTP a message that does
  not decrypt has an `Offset` and no `Record`, since a JSON reply carries no records. Under `CommitPolicy.OnRead`, a
  start at a timestamp or at `Last` first reads without a commit to find its offset. If the framing of that reply is
  malformed, the error has no `Skip`, because the reply tells no offset.
- With `CommitPolicy.Manual`, `CommitAsync` stores a checkpoint. If the store has an unknown outcome, `CommitAsync`
  throws `VsrRequestOutcomeUnknownException`. The reader then releases the store in the client, so a retry can
  store. With `CommitPolicy.OnRead` the server stores the
  offset of each read, the reader reads only while `NextAsync` waits, and `CloseAsync` moves the offset back to
  the last batch the application took. The start of `WithStart` applies only to a partition without a stored
  offset. A partition with one resumes after it. A timestamp or `Last` position first finds its first message
  with a read that stores nothing. The reader then reads on from that offset. A `Last` start delivers the last
  `Count` messages. A read whose reply was lost is repaired: the next read finds the
  messages that it stored, and the reader reads them again by offset without a commit, up to the end that the
  server stored. `CloseAsync` also moves the offset back before a lost read that nobody took. A partition whose
  batches nobody took moves before the first of them, and `CloseAsync` deletes only an offset that exists. If a
  store or delete of `CloseAsync` has an unknown outcome, the close fails. The reader then releases it in the
  client, so a later reader of the partition can write.
  A `SeekAsync` to an offset above 0 first stores the offset before it, so a restart resumes at the sought offset.
  If the partition has a stored offset, a `SeekAsync` to offset 0 or `PollingStrategy.First()` deletes it,
  because a read never moves the offset back. A `SeekAsync` to a timestamp first reads one message from the
  timestamp without a commit and then seeks to the offset of that message. Without a message it stores nothing.
  Every other `SeekAsync` stores nothing. No read of the partition starts while a seek runs. The seek waits for
  every committing read of the partition in flight before it writes, and it moves only after its writes succeed.
  A failed read, store, lookup or delete fails the seek, so the next read goes on from the old position. A store
  or delete can end with an unknown outcome (`VsrRequestOutcomeUnknownException`). It can still move the stored
  offset, so the reader treats it as a lost read: a next read that jumps past the old position reads the skipped
  messages again. The seek looks up the stored offset first. After an unknown outcome, `CloseAsync` restores the
  offset from before the write. That is the last delivered message, or the offset before an undelivered batch or a
  lost read. Without these, it is the stored offset that the seek found. Without a stored offset, `CloseAsync`
  deletes the offset. Before the first read of the partition, the reader also reads on after that stored offset. A
  cancel before the first write stops the seek, and nothing changes. A cancel
  after it returns at once, and the seek ends in the background: its writes complete, and if they succeed, the
  reader moves. The seeks of one partition run one at a time, in the order they start, and `CloseAsync` waits for
  them.
- With `CommitPolicy.OnRead`, the reader keeps committed batches after a partition leaves. If the partition leaves before the reader recovers a lost read, `NextAsync` throws a `ReadException` with status 14010. Its `Lost` range starts at the first unread offset. `OffsetRange.Last` is null if the end is unknown. A loss from a previous assignment does not stop the current one. `CloseAsync` cannot rewind a partition that left, so the group can lose unread batches from that partition.
- With `CommitPolicy.Auto(new AutoCommit { Interval, Every, After })` the reader counts each batch, when
  `NextAsync` returns it (`CommitAfter.Delivery`), at the next `NextAsync` or `CloseAsync`
  (`CommitAfter.Processing`), or on `Mark` (`CommitAfter.Marked`), and stores the latest counted position at the
  interval, on the event (`CommitEvery.Message`, `Messages(n)` or `Batch`), and in `CloseAsync`.
  `AutoCommit.Default` stores every 10,000 messages or 5 seconds after processing. If a store has an unknown
  outcome, the reader releases it in the client, so the next store of the partition is not blocked.
- `WithPrefetch` sets the requested budgets for reading ahead, 16 MiB and 16,000 messages by default. Each
  effective budget holds at least 32 full batches: 32 times `MaxBytes` and 32 times `Count`. With the default
  budgets and options the reader reads ahead up to 32 MiB and 32,000 messages. Without options a read waits up
  to 5 seconds. A fetch puts the partitions that it served last at its end, so each partition gets its turn.
  After a refused read or a failed refresh the reader waits its retry interval.
- At most 32 reads of one reader run at once. Each primary gets one fetch before any primary gets a second one,
  and the primaries left out go first next time. A partition whose last read ended before its head then gets a
  fetch of its own with the full `Count` and `MaxBytes`. Such a fetch starts only while the budgets have room for
  its batch. The quiet partitions of a primary share one fetch, which waits on the server. Partitions that read
  alone take turns and leave one read for each primary. With `CommitPolicy.OnRead` the reader starts those
  fetches only while `NextAsync` waits, and each partition is in one committing read at a time.
- With `CommitPolicy.OnRead`, the server stores the offset of each read before the application takes its batch.
  A crash, or a reader that stops without `CloseAsync`, loses the batches that the reader held: up to the
  effective budget, which holds at least 32 batches.
  `CommitPolicy.Auto` or `CommitPolicy.Manual` stores offsets after delivery instead.

## Offset Management

### Storing Offsets

Store the current consumer position:

```c#
await client.StoreOffsetAsync(
    Consumer.New(1),
    Identifier.String("my-stream"),
    Identifier.String("my-topic"),
    offset: 42,
    partitionId: 0
);
```

`StoreConsumerPositionAsync` stores the offset of a `Checkpoint` under the partition history that delivered its
message, so a store after the partition was deleted and recreated fails with status 87 instead of landing on
the new partition.

### Retrieving Offsets

Get the current stored offset:

```c#
var offsetInfo = await client.GetOffsetAsync(
    Consumer.New(1),
    Identifier.String("my-stream"),
    Identifier.String("my-topic"),
    partitionId: 0
);

Console.WriteLine($"Stored offset: {offsetInfo!.StoredOffset}");
```

### Deleting Offsets

Clear stored offsets:

```c#
await client.DeleteOffsetAsync(
    Consumer.New(1),
    Identifier.String("my-stream"),
    Identifier.String("my-topic"),
    partitionId: 0
);
```

## System Operations

### Cluster Information

Get cluster metadata and node information:

```c#
var metadata = await client.GetClusterMetadataAsync();
```

Get the name, geo origin and id of the cluster, to check which cluster the client reached:

```c#
var identity = await client.GetClusterIdentityAsync();
```

### Server Statistics

Retrieve server performance metrics:

```c#
var stats = await client.GetStatsAsync();
```

### Health Checks

Verify server connectivity:

```c#
await client.PingAsync();
```

### Client Information

Get information about connected clients:

```c#
var clients = await client.GetClientsAsync();
var currentClient = await client.GetMeAsync();
```

### Snapshots

Capture a system snapshot as a compressed ZIP archive:

```c#
var snapshotBytes = await client.GetSnapshotAsync(
    SnapshotCompression.Zstd,
    new List<SystemSnapshotType>
    {
        SystemSnapshotType.ServerLogs,
        SystemSnapshotType.ServerConfig,
        SystemSnapshotType.ResourceUsage
    }
);

// Or capture everything
var fullSnapshot = await client.GetSnapshotAsync(
    SnapshotCompression.Deflated,
    new List<SystemSnapshotType> { SystemSnapshotType.All }
);
```

Available compression methods: `Stored`, `Deflated`, `Bzip2`, `Zstd`, `Lzma`, `Xz`.

Available snapshot types: `FilesystemOverview`, `ProcessList`, `ResourceUsage`, `Test`, `ServerLogs`, `ServerConfig`,
`All`.

### List Pages

`GetStreamsAsync`, `GetTopicsAsync`, `GetConsumerGroupsAsync` and `GetUsersAsync` return a whole list. Over TCP, each of them reads the list in pages of at most 1,000 items, so the result is not one consistent read. An entity that someone creates or deletes during the walk can appear or not appear. Every page keeps the sign-in and the call deadline that the walk started with. If the server answers a page with the same cursor that the client sent, the walk fails with a `MalformedResponseException`.

Over HTTP, they read the whole list in one reply. The server builds that reply from pages of 1,000 items, so it is not one consistent read either.

`GetStreamsPageAsync`, `GetTopicsPageAsync`, `GetPartitionsPageAsync`, `GetConsumerGroupsPageAsync` and `GetUsersPageAsync` return one page. To read the next page, send the same query with the `Next` of the page as its cursor. A page can be empty and still have a `Next`.

```c#
var query = new NamedPageQuery();
while (true)
{
    var page = await client.GetStreamsPageAsync(query);
    foreach (var stream in page.Items)
    {
        Console.WriteLine($"{stream.Id} {stream.Name}");
    }

    if (page.Next is null)
    {
        break;
    }

    query = query with { Page = query.Page with { Cursor = page.Next } };
}
```

A `PageQuery` holds `Order`, `Descending`, `Limit` and `Cursor`. `Order` selects `PageOrder.Id` or `PageOrder.Created`, and `Descending` reverses it. The stream, topic, consumer group and user page methods take a `NamedPageQuery`, which holds a `PageQuery` as `Page` and an optional `Name`. `Name` keeps the entries whose name holds the text, case-sensitive. `GetPartitionsPageAsync` takes a `PageQuery`, which has no name.

The client refuses a query that breaks the page rules with an `IggyInvalidStatusCodeException` for invalid command (code 3), before it sends anything. Examples are a limit outside 1 to 1000 and a name that is empty or longer than 255 bytes. A `PageCursor` prints and parses as the `pg1_` text form that the HTTP API and the CLI use. The client does not read the bytes of a cursor. The server refuses a cursor that it cannot use, also with invalid command.

### Metadata Changes

`GetMetadataChangesAsync` reads the node's change log: one record per public result of a committed metadata operation, such as a stream created, a topic renamed, a user's permissions changed or a session closed. A mirror keeps a cursor, asks for the records after it, and stores the returned `Next` cursor. The call needs root or the global `ManageServers` permission and works over TCP and HTTP.

```c#
var query = new MetadataChangesQuery { Groups = [MetadataChangeGroup.Streams, MetadataChangeGroup.Topics] };
while (true)
{
    var page = await client.GetMetadataChangesAsync(query);
    switch (page.Status)
    {
        case MetadataChangeStatus.Ok:
            foreach (var record in page.Records)
            {
                Console.WriteLine($"op {record.Op} by {record.ActorUserId}: {record.Kind}");
            }

            if (page.Next is { } next)
            {
                query = query with { Start = MetadataChangeStart.After(next) };
            }

            if (!page.HasMore)
            {
                await Task.Delay(TimeSpan.FromSeconds(1));
            }

            break;
        case MetadataChangeStatus.Behind:
            await Task.Delay(TimeSpan.FromMilliseconds(100));
            break;
        default:
            query = query with { Start = await RebuildAsync(client, query.Groups) };
            break;
    }
}

// Pages the current state, then returns the position to follow from.
static async Task<MetadataChangeStart> RebuildAsync(IIggyClient client, IReadOnlyList<MetadataChangeGroup> groups)
{
    var query = new MetadataChangesQuery { Start = MetadataChangeStart.Current(), Groups = groups };
    while (true)
    {
        var page = await client.GetMetadataChangesAsync(query);
        if (page.Status == MetadataChangeStatus.Behind)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(100));
            continue;
        }

        if (page.Status != MetadataChangeStatus.Ok)
        {
            query = query with { Start = MetadataChangeStart.Current() };
            continue;
        }

        foreach (var item in page.Items)
        {
            Console.WriteLine($"{item.Group}: {item.Body.GetType().Name}");
        }

        if (page.CurrentPageToken is { } token)
        {
            query = query with { Start = MetadataChangeStart.Current(token) };
        }
        else if (page.Next is { } anchor)
        {
            return MetadataChangeStart.After(anchor);
        }
        else
        {
            query = query with { Start = MetadataChangeStart.Current() };
        }
    }
}
```

`Expired` means the log no longer holds the history after the cursor, and `Reset` means the cursor belongs to another history, for example after the data directory was rebuilt. Either way the mirror rebuilds from current state pages and then follows the changes after the anchor they return.

Current pages need the parent groups of every selected group, for example `Topics` with `Streams`. Keep a rebuilt state private until a change page answers `Ok` with `HasMore` false and a `HeadOp` at or above the last current page's.

A cursor's `ToString()` is its `mc1_` text, which `MetadataChangeCursor.Parse` reads back, so a mirror can store it. A query the rules refuse fails with code 3 before anything is sent, and a record of a kind this SDK does not know arrives as `MetadataUnknownBody` or `MetadataUnknownJsonBody`.

### Segment Management

Delete up to N of the oldest sealed segments from a partition. The active segment is retained:

```c#
await client.DeleteSegmentsAsync(
    Identifier.String("my-stream"),
    Identifier.String("my-topic"),
    partitionId: 1,
    segmentsCount: 2
);
```

## Event Subscription

`client.State` reports the current TCP connection state. Each subscriber has its own queue. Callbacks run in order outside client locks, so a slow handler delays only its own events. A queued event can still arrive after `Dispose`. HTTP reports `Authenticated` to keep the publisher active and emits no connection events.

```c#
Func<ConnectionStateChangedEventArgs, Task> handler = async args =>
{
    Console.WriteLine($"Current connection state: {args.CurrentState}");
    await Task.CompletedTask;
};

client.SubscribeConnectionEvents(handler);

// Later
client.UnsubscribeConnectionEvents(handler);
```

## Advanced: IggyPublisher

High-level publisher with background sending and retries. Retry settings apply to background sends;
`maxAttempts` includes the first send. Await the queue drain before disposal:

```c#
using System.Buffers;
using System.Text;
using System.Text.Json;
using Apache.Iggy;
using Apache.Iggy.Consumers;
using Apache.Iggy.Kinds;
using Apache.Iggy.Messages;
using Apache.Iggy.Publishers;

await using var publisher = IggyPublisherBuilder.Create(
    client,
    Identifier.String("my-stream"),
    Identifier.String("my-topic")
)
.WithPartitioning(Partitioning.None())
.WithBackgroundSending(enabled: true, batchSize: 100)
.WithRetry(maxAttempts: 3)
.Build();

await publisher.InitAsync();

var messages = new List<Message>
{
    new(Guid.NewGuid(), "Message 1"u8.ToArray()),
    new(0, "Message 2"u8.ToArray())
};

await publisher.SendMessagesAsync(messages);

// Drain the background queue, then dispose
await publisher.WaitUntilAllSendsAsync();
```

For automatic object serialization, use the typed variant:

```c#
await using var publisher = IggyPublisherBuilder<Order>.Create(
    client,
    Identifier.String("orders-stream"),
    Identifier.String("orders-topic"),
    new OrderSerializer()
).Build();

await publisher.InitAsync();
await publisher.SendAsync(new List<Order> { new(Guid.NewGuid(), 99.90m) });

record Order(Guid OrderId, decimal Amount);

class OrderSerializer : ISerializer<Order>
{
    public void Serialize(Order data, IBufferWriter<byte> writer) =>
        writer.Write(JsonSerializer.SerializeToUtf8Bytes(data));
}
```

## Advanced: IggyConsumer

High-level consumer on a `PartitionReader`, one message at a time, standalone over partitions or as a member of
a consumer group:

```c#
using System.Text;
using Apache.Iggy;
using Apache.Iggy.Consumers;
using Apache.Iggy.Contracts;
using Apache.Iggy.Kinds;

await using var consumer = IggyConsumerBuilder.Create(
    client,
    Identifier.String("my-stream"),
    Identifier.String("my-topic"),
    Consumer.New(1)
)
.WithPartitions(0, 1)
.WithPollingStrategy(PollingStrategy.Next())
.WithPollOptions(new PollOptions { MaxWait = TimeSpan.FromSeconds(5) })
.Build();

await consumer.InitAsync();

await foreach (var message in consumer.ReceiveAsync())
{
    var payload = Encoding.UTF8.GetString(message.Message.Payload);
    Console.WriteLine($"Offset {message.CurrentOffset}: {payload}");
    await consumer.CommitAsync(message.Checkpoint!);
}
```

For consumer groups (load-balanced across multiple consumers), with the client storing the offsets:

```c#
await using var consumer = IggyConsumerBuilder.Create(
    client,
    Identifier.String("my-stream"),
    Identifier.String("my-topic"),
    Consumer.Group("my-group")
)
.WithConsumerGroup("my-group", createIfNotExists: true)
.WithPollingStrategy(PollingStrategy.Next())
.WithPollOptions(new PollOptions { MaxWait = TimeSpan.FromSeconds(5), Commit = CommitPolicy.Auto() })
.Build();

await consumer.InitAsync();

await consumer.ConsumeAsync(async (message, token) =>
{
    await HandleAsync(message, token);
});
```

Breaking out of a receive loop keeps the unread remainder of its batch. A later receive loop or `ConsumeAsync`
continues with the next message. This also applies to typed and rented messages. Use one receive or handler loop
at a time. An overlapping loop throws `InvalidOperationException`. A successful seek discards the remainder of the sought
partition's batch.

If the create of the group or the join has an unknown outcome, the consumer abandons it in the client at once.
Then `InitAsync` throws `VsrRequestOutcomeUnknownException`, and the next `InitAsync` can create the group and join.
A join that landed keeps the member in the group until the session ends.

`CommitPolicy` decides who stores the offsets:

- `CommitPolicy.Manual` (default): the application commits `ReceivedMessage.Checkpoint` with `CommitAsync`.
- `CommitPolicy.OnRead`: the server stores the offset of each read. The consumer reads only while the loop
  waits, and `ShutdownAsync` moves the offset back to the last message handed over. A partition that leaves the
  assignment still hands over the batches that the server stored for it. `ShutdownAsync` does not move the offset
  of a partition that left. So the batches of that partition that the loop did not take before the shutdown are
  lost for the group. The polling strategy applies only to a partition without a stored offset. A partition with
  one resumes after it. A consumer with an encryptor refuses it, because a batch that does not decrypt would be
  stored.
- `CommitPolicy.Auto` stores the latest counted position at the configured interval or event, when a partition leaves, and on shutdown. `CommitAfter.Delivery` counts each message on delivery. `CommitAfter.Processing` counts it when the receive stream advances, another loop starts or the handler succeeds. `CommitAfter.Marked` counts only calls to `Mark(checkpoint)`.

If a handler throws, `ConsumeAsync` reports its error. Under `CommitAfter.Processing`, `CommitAfter.Marked` or `CommitPolicy.Manual`, the next loop delivers that message again. Use `SeekAsync` to skip a message that always fails.

A read error that the reader retries by itself does not end the loop, it reaches `SubscribeToErrorEvents`. An error
that stops a partition (`StopsPartition`) ends the loop with its `ReadException`, as a message that does not decode
does, whose `Skip` passes it: six refusals in a row such as status 41 (Unauthorized), status 87 (HistoryUnavailable)
for a position whose history is gone, status 96 (TieredReadFailed) at the first one, and status 80 for a `Last` start whose first message is above the byte limit of
a read. The partition reads nothing until `SeekAsync`, and `IsResumable` says that a seek to `PollingStrategy.Next()`
reads it again after its stored offset. A stop while a committing read that lost its reply is still pending reports
that read as status 14010 instead, since a seek to Next would skip what it stored.

A lost read ends the loop with `ReadException` and status 14010. The `First` field of `ReadException.Lost` gives the first offset at risk. `Last` is `null` when the end is unknown. If `StopsPartition` is true, use `SeekAsync` before you read that partition again. Otherwise the next loop can continue. A loss from an earlier assignment never stops the current assignment.

`DisposeAsync` calls `ShutdownAsync()`. Shutdown waits for a running handler, counts the last streamed message under `CommitAfter.Processing`, stores or rewinds offsets and leaves the group.

If a handler calls `ShutdownAsync`, the call requests shutdown and returns immediately. After the handler succeeds, `ConsumeAsync` counts the message under `CommitAfter.Processing`, closes the reader and reports any close error. If both the handler and the close fail, `ConsumeAsync` reports the handler error. A later `ShutdownAsync` call reports the close error.

The first call supplies the token for `CloseAsync`. Cancellation stops retries of a refused write's owner lookup. Those retries also stop ten seconds after close starts. The refusal still reaches the caller. The token does not interrupt a handler or an offset write already in progress. During an outage, shutdown can take one request timeout per partition with a pending write.

For automatic deserialization:

```c#
var builder = IggyConsumerBuilder<OrderEvent>.Create(
    client,
    Identifier.String("orders-stream"),
    Identifier.String("orders-topic"),
    Consumer.Group("order-processors"),
    new OrderDeserializer()
);
builder.WithPollingStrategy(PollingStrategy.Next());
builder.WithPollOptions(new PollOptions { Commit = CommitPolicy.Auto() });

await using var consumer = builder.Build();
await consumer.InitAsync();

await foreach (var message in consumer.ReceiveDeserializedAsync())
{
    if (message.Status == MessageStatus.Success)
    {
        Console.WriteLine($"Order: {message.Data?.OrderId}");
    }
}

record OrderEvent(Guid OrderId, decimal Amount);

class OrderDeserializer : IDeserializer<OrderEvent>
{
    public OrderEvent Deserialize(ReadOnlyMemory<byte> data) =>
        JsonSerializer.Deserialize<OrderEvent>(data.Span)!;
}
```

### Geo consumer

`IggyConsumerBuilder.WithShadows()` builds an `IggyGeoConsumer`, which reads a
[geo topic](../../core/server/docs/GEO_TOPICS.md#consumers) and its shadow topics as one consumer. Each topic has its
own group of the same name, with its own offsets. A `GeoReceivedMessage` names the `Origin` of its message, and a
`GeoReadException` the origin and the stream of the topic that failed:

```c#
await using var consumer = IggyConsumerBuilder.Create(
    client,
    Identifier.String("orders"),
    Identifier.String("payments"),
    Consumer.Group("billing")
)
.WithShadows()
.Build();

await consumer.InitAsync();

await foreach (var message in consumer.ReceiveAsync())
{
    Console.WriteLine($"{message.Origin}: {message.CurrentOffset}");
    await consumer.CommitAsync(message.Checkpoint);
}
```

## API Reference

The SDK provides the following main interfaces:

- **IIggyClient** - Main client interface (aggregates all features)
- **IIggyPublisher** - Per-call message publishing interface
- **IIggyConsumer** - Per-call message consumption interface
- **IIggyStream** - Stream management
- **IIggyTopic** - Topic management
- **IIggyOffset** - Offset management
- **IIggyConsumerGroup** - Consumer group operations
- **IIggyPartition** - Partition operations
- **IIggySegment** - Segment management
- **IIggyUsers** - User and authentication management
- **IIggySystem** - System and cluster operations
- **IIggyPersonalAccessToken** - Personal access token management

Additionally, builder-based APIs are available:

- **IggyPublisherBuilder** / **IggyPublisherBuilder<T>** - Fluent publisher configuration
- **IggyConsumerBuilder** / **IggyConsumerBuilder<T>** - Fluent consumer configuration

## Running Examples

Examples are located in `examples/csharp/src/` in root iggy directory. Available examples:

- **GettingStarted** - Basic producer/consumer setup
- **Basic** - Simple message publishing and consuming
- **MessageHeaders** - Using custom message headers
- **MessageEnvelope** - Envelope pattern for message serialization
- **NewSdk** - High-level IggyPublisher/IggyConsumer API

Start the matching source server from the repository root (use configured credentials for an existing data directory):

```bash
IGGY_ROOT_USERNAME=iggy IGGY_ROOT_PASSWORD=iggy cargo run --bin iggy-server
```

Run an example from the `examples/csharp/` directory. Run TcpTls from the repository root so its
certificate paths resolve:

```bash
dotnet run -c Release --project src/GettingStarted/Iggy_SDK.Examples.GettingStarted.Producer
dotnet run -c Release --project src/GettingStarted/Iggy_SDK.Examples.GettingStarted.Consumer
```

## Integration Tests

Integration tests are located in `Iggy_SDK.Tests.Integration/`. Tests can run against:

- A dockerized Iggy server with TestContainers
- A local Iggy server (set `IGGY_SERVER_HOST` environment variable)

### Requirements

- .NET 10 SDK
- Docker (for TestContainers tests)

### Running Integration Tests Locally

#### 1. Dockerization

The suite runs against `iggy-server`. TCP only: the SDK frames TCP with the
VSR wire protocol, the cluster serves reads from the primary, and the HTTP surface has no equivalent path to
route them through.

```bash
cargo build --bin iggy-server --bin iggy

docker build --no-cache -f core/server/Dockerfile --platform linux/amd64 --target runtime-prebuilt --build-arg PREBUILT_IGGY_SERVER=target/debug/iggy-server --build-arg PREBUILT_IGGY_CLI=target/debug/iggy --build-arg LICENSE_STAGE=license-skip -t iggy-server:test .
```

#### 2. Build the Test Project

```bash
dotnet build foreign/csharp/Iggy_SDK.Tests.Integration
```

#### 3. Run test

```bash
cd foreign/csharp
export IGGY_SERVER_DOCKER_IMAGE=iggy-server:test
dotnet test -f net10.0 --project Iggy_SDK.Tests.Integration --no-build --verbosity diagnostic
```

`IGGY_SERVER_DOCKER_IMAGE` defaults to `iggy-server:test`, so the export above is only needed to point
at a different image. Rider and Visual Studio need nothing configured.

## Useful Resources

- [Iggy Documentation](https://iggy.apache.org/docs/)
- [NuGet Package](https://www.nuget.org/packages/Apache.Iggy)

## ROADMAP - TODO

- [ ] Error handling with status codes and descriptions
- [ ] Add support for `ASP.NET Core` Dependency Injection
