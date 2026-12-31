<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-darkbg.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg">
    <img alt="Apache Iggy" src="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg" width="320">
  </picture>
</div>

# Swift SDK for Iggy

[apache/iggy-swift-sdk](https://github.com/apache/iggy-swift-sdk) is a mirror of
[apache/iggy/foreign/swift](https://github.com/apache/iggy/tree/master/foreign/swift).
Open issues and pull requests in [apache/iggy](https://github.com/apache/iggy).

Official Swift client SDK for [Apache Iggy](https://iggy.apache.org) message streaming.

The client is a TCP connection with optional TLS that speaks the consensus protocol,
signs in, keeps the session alive with a heartbeat, reconnects, and follows the cluster
leader. It manages streams, topics, partitions, segments, users, personal access tokens,
and consumer groups, sends and polls messages, stores consumer offsets, produces with a
batching producer, and consumes with a consumer that tracks and commits its position.
A runnable producer and consumer live in [`examples/swift`](https://github.com/apache/iggy/tree/master/examples/swift), and the
conformance corpus that every SDK shares runs against this one through
[`conformance/agents/swift`](https://github.com/apache/iggy/tree/master/conformance/agents/swift).

The development branch supports the consensus wire protocol and checks commitment proof during
automatic retries. As the Rust SDK does, it keeps a replicated write with an unknown
outcome in its lane until the caller resolves or abandons it. The metadata writes share
one lane, and the sends and offset writes of one partition share another. A lane takes
one write at a time, and the next one waits. The pending writes have the limits of the
Rust SDK. Unlike the Rust SDK, it keeps no offset store or delete with an unknown outcome.

## Requirements

- Swift 6.0 or later (Swift 6 language mode, strict concurrency)
- macOS 13, iOS 16, tvOS 16, watchOS 9, visionOS 1, or Linux with a Swift 6 toolchain
- An Iggy server that speaks the consensus protocol (`iggy-server` from `apache/iggy`)

The SDK depends on [SwiftNIO](https://github.com/apple/swift-nio),
[swift-nio-ssl](https://github.com/apple/swift-nio-ssl),
[swift-log](https://github.com/apple/swift-log), and
[swift-crypto](https://github.com/apple/swift-crypto) for the SHA-256 behind stream key fingerprints.

## Installation

Add the SDK to your Swift package and the `Iggy` product to your target.

```swift
// Package.swift
dependencies: [
    .package(url: "https://github.com/apache/iggy-swift-sdk.git", exact: "0.2.0")
],
targets: [
    .target(name: "MyApp", dependencies: [.product(name: "Iggy", package: "iggy-swift-sdk")])
]
```

If you previously depended on `apache/iggy`, change the URL and the package identity
from `iggy` to `iggy-swift-sdk`, then run `swift package resolve`. Keep `import Iggy`.
SwiftPM versions are available only in the SDK mirror.

For SDK 0.2.0 and Iggy server 0.10.0, see the
[Swift installation and usage guide](https://github.com/apache/iggy/blob/master/docs/sdk/swift/intro.mdx).
The examples below follow the development branch.

For development, replace `exact: "0.2.0"` with `branch: "main"` or pin an
[edge snapshot](https://github.com/apache/iggy-swift-sdk/tags) such as `exact: "0.2.1-edge.4"`.

For local development in a checkout of `apache/iggy`, SwiftPM names a path dependency after its directory.

```swift
dependencies: [
    .package(path: "../iggy/foreign/swift")
],
targets: [
    .target(name: "MyApp", dependencies: [.product(name: "Iggy", package: "swift")])
]
```

## Usage

Create a client, connect, and manage resources. With `autoLogin` set, `connect()` signs
in and every reconnect restores the session:

```swift
import Iggy

let client = IggyClient(address: "localhost:8090", autoLogin: .usernamePassword(username: "iggy", password: "iggy"))
try await client.connect()
let stream = try await client.createStream(name: "orders")
let topic = try await client.createTopic(streamID: "orders", name: "created", options: .init(partitionsCount: 3))
await client.shutdown()
```

One client can serve many tasks. While the server holds a deferred poll or fetch, the client can send other requests on the same connection. In a cluster, sends go to the partition primary. A send reuses the coordinator connection when its endpoint and session match the primary. Otherwise the client opens a data connection to that primary and binds it to the same session. Polls and offset writes also use data connections in a cluster.

With automatic reconnection disabled, a closed data connection stays closed until the next `connect()`. Calling `disconnect()` cancels outstanding polls and fetches and closes the connections until the next `connect()`. Calling `shutdown()` closes the client for good.

A request that runs out of time or whose task is cancelled ends alone, and the connection stays.
A logout is the exception. Once a logout frame may have been written, the server may already have
ended the session before answering, so a failed logout withdraws automatic sign-in and resets the
session locally: the next request fails with `disconnected` or `unauthenticated` and never signs
back in automatically. If the server
goes silent, the client closes the connection, and the next request dials again. A deferred poll
or fetch that lost its connection, also to an eviction, goes again with the rest of its wait.
One that reads from `.next` and every request with `.onRead` fail instead.

### Configuration

`ClientConfiguration` carries the address, TLS, the credentials to sign in with, the
reconnection policy, the heartbeat interval, and the connect and request timeouts:

```swift
var configuration = ClientConfiguration(address: "iggy.example:8090")
configuration.autoLogin = .personalAccessToken(token)
configuration.tls = TLSOptions(caFile: "/etc/iggy/ca.pem")
configuration.reconnection = ReconnectionOptions(maxRetries: 5, interval: .seconds(2))
let client = IggyClient(configuration: configuration)
```

The server certificate is verified against the system roots, or against `caFile` when
set, and against the host of the address unless `TLSOptions.domain` names another one.

### Connection strings

A client can also take a TCP connection string. The credentials
become the auto-login, either `username:password` or a personal access token alone:

```swift
let client = try IggyClient(connectionString: "iggy://iggy:iggy@localhost:8090?tls=true&tls_ca_file=/etc/iggy/ca.pem")
let configuration = try ClientConfiguration(connectionString: "iggy+tcp://\(token)@[::1]:8090?reconnection_retries=5")
```

The options are `tls`, `tls_domain`, `tls_ca_file`, `reconnection_retries` (a count or
`unlimited`), `reconnection_interval`, `reestablish_after`, `heartbeat_interval`, `nodelay`,
`max_pending_operations`, and `max_pending_operation_bytes`. Durations take the spellings
of the Rust SDK, such as `500ms`, `5s`, or `1h 30m`. An unknown option or a malformed
value fails with `invalidConnectionString`, and a bad retry count with
`invalidNumberValue`. Only the `iggy://` and `iggy+tcp://` schemes are accepted.

Swift does not yet accept the Rust TCP options `reconnection_max_retries` and
`tls_validate_certificate`. Rust reports an invalid retry count as
`InvalidConnectionString`. Cross-SDK connection-string compatibility is tracked
in [#4883](https://github.com/apache/iggy/issues/4883).

Swift and Rust both accept only `true` or `false` for `tls` and `nodelay`.

Some options read differently than in Rust:

- Without `nodelay` the client keeps Nagle off, its own default.
- `reconnection_interval` is the full pause between rounds over the endpoints. Rust
  takes it as the base of a jittered backoff capped at 10 seconds.
- `reestablish_after` is how long after the last successful connection the client
  waits before redialing that endpoint. Rust takes it as the uptime that resets the
  backoff. A client of a single node dials only the address it was given, because the
  node can advertise one that does not reach it.
- A request that needs the connection waits for the redial, up to the request timeout
  (30 seconds by default), and fails when the wait, or the `reconnection_interval`
  pause, outlasts it. An explicit `connect()` waits it out.
- `max_pending_operations` and `max_pending_operation_bytes` set `pendingOperations`,
  as in Rust. A limit above `Int.max` counts as `Int.max`.

### Resource options

Streams, topics, and users carry options. A create call takes a typed options value, and an update names only the keys it changes, plus the keys to return to their defaults. Every other key keeps its stored value:

```swift
let key = try EncryptionKey.decode(base64: base64Key)
let stream = try await client.createStream(name: "payments", options: StreamCreateOptions(encryptionKey: key))
let topic = try await client.createTopic(
    streamID: "payments", name: "orders",
    options: TopicCreateOptions(partitionsCount: 3, messageExpiry: .after(.seconds(604_800)), partitionResizePolicy: .fixed))
try await client.updateStream("payments", options: StreamUpdateOptions(name: "payments-v2"))
try await client.updateTopic(
    streamID: "payments-v2", topicID: "orders", options: TopicUpdateOptions(messageExpiry: .after(.seconds(86_400)), reset: [.maxTopicSize]))
try await client.updateUser("alice", options: UserUpdateOptions(status: .inactive))
```

Only `message_expiry`, `max_topic_size`, `local_retention_age` and `local_retention_size` can be reset. An update can turn `tiered_storage` on, never off. Compression and the other topic settings are fixed at create, and no stream or user key is resettable yet. A typed update that breaks these rules fails before anything is sent, with the error the server would return.

A geo topic takes six durations of its own: `freshUploadInterval`, `consumerOffsetUploadInterval`, `positionsPublishInterval`, `tombstoneGrace`, `positionsResumeTimeout` and `longTermRewriteMaxInterval`. Each travels as whole microseconds and overrides the server setting of the same name, and nil leaves that setting. Zero is a value and is sent.
An update can set them, and only they and the read cache settings below may change on a geo topic, but it cannot reset them. A normal topic refuses them. `Topic` and `TopicDetails` read them back, nil when unset.

Any topic takes two read cache settings in bytes, `readCacheSizeBytes` and `readAheadBytes`. Each overrides the `[tiered_storage]` server setting of the same name on every node, and nil leaves that setting.
`readCacheSizeBytes` is the memory each node keeps for what the topic's reads fetch from the object store, divided between its partitions, and `readAheadBytes` is the most that readahead fetches in front of a sequential reader.
Zero turns each one off and is sent. Any other value is at least 512 KiB for the cache and 128 KiB for readahead. An update can change them on any topic, geo included, but cannot reset them. `Topic` and `TopicDetails` read them back, nil when unset.

Everything else, such as a taken name or a missing resource, is refused by the server. `describeOptions(scope:)` lists every key of a scope with flags saying what an update may do with it. Renaming the signed-in user, through `username` or a raw `username` entry, moves the credentials later reconnects use.

Keys this SDK has no typed member for go in `raw`, values as strings the server parses, and reset names in `rawReset`. The server alone decides on a patch that carries either, since it may know keys this SDK does not:

```swift
try await client.updateTopic(streamID: "payments-v2", topicID: "orders", options: TopicUpdateOptions(rawReset: ["future_retention"]))
```

`StreamCreateOptions.encryptionKey` gives the stream its own data key. It must be 32 random bytes, never derived from a password. It travels inside the create request over whatever transport the client uses, so protecting it in transit with TLS is the caller's choice.

The server stores it wrapped and never returns it: reads report `encryptionKeySource`, `encryptionKeyFingerprint`, and `encryptionKekFingerprints`, and `EncryptionKey.fingerprint(_:)` computes the fingerprint of a key to compare. Without a key, a server with encryption enabled generates one for the stream.

### List pages

The paginated API requires a development build. With SDK 0.2.0, use `getStreams()` to read all streams.

`getStreams()`, `getTopics(streamID:)`, `getConsumerGroups(streamID:topicID:)` and `getUsers()` return a whole list. Each of them reads the list in pages of at most 1,000 items, so the result is not one consistent read. An entity that someone creates or deletes during the read can appear or not appear. The read keeps the sign-in it started with, and one request timeout covers every page. If the server answers with the cursor it was sent, the read fails with `invalidCommand`.

`getStreamsPage(_:)`, `getTopicsPage(streamID:query:)`, `getPartitionsPage(streamID:topicID:query:)`, `getConsumerGroupsPage(streamID:topicID:query:)` and `getUsersPage(_:)` return one page. To read the next page, send the same query with the `next` of the page as its `cursor`. A page can be empty and still have a `next`:

```swift
func printStreams(_ client: IggyClient) async throws {
    var query = NamedPageQuery()
    while true {
        let page = try await client.getStreamsPage(query)
        for stream in page.items {
            print(stream.id, stream.name)
        }
        guard let next = page.next else {
            return
        }
        query.page.cursor = next
    }
}
```

A `PageQuery` holds `order`, `descending`, `limit` and `cursor`. `order` selects `.id` or `.created`, and `descending` reverses it. The stream, topic, consumer group and user page methods take a `NamedPageQuery`, which holds a `PageQuery` in `page` and an optional `name`. `name` keeps the entries whose name holds the text, case-sensitive. The partitions page method takes a `PageQuery`, which has no name.

The client refuses a query that breaks the page rules with `invalidCommand`, before it sends anything. Examples are a limit outside 1 to 1000 and a name that is empty or longer than 255 bytes. A `PageCursor` prints as the `pg1_` text form that the HTTP API and the CLI use, and `PageCursor(text:)` reads it back. The client does not read the bytes of a cursor. The server refuses a cursor that it cannot use, also with `invalidCommand`.

### Metadata changes

`getMetadataChanges(_:)` reads the node's change log: one record per public result of a committed metadata operation, such as a stream created, a topic renamed, a user's permissions changed, or a session closed. A mirror keeps a cursor, asks for the records after it, and stores the returned `next` cursor. The call needs root or the global `manageServers` permission:

```swift
func follow(_ client: IggyClient, groups: [MetadataChangeGroup]) async throws {
    var query = MetadataChangesQuery(start: .latest, groups: groups)
    while true {
        let page = try await client.getMetadataChanges(query)
        switch page.status {
        case .ok:
            for record in page.records {
                print("op \(record.op) by \(String(describing: record.actorUserID)): \(record.change)")
            }
            if let next = page.next {
                query.start = .after(next)
            }
            if !page.hasMore {
                try await Task.sleep(for: .seconds(1))
            }
        case .behind:
            try await Task.sleep(for: .milliseconds(100))
        case .expired, .reset:
            query.start = try await rebuild(client, groups: groups)
        }
    }
}

/// Pages the current state, then returns the position to follow from.
func rebuild(_ client: IggyClient, groups: [MetadataChangeGroup]) async throws -> MetadataChangeStart {
    var query = MetadataChangesQuery(start: .current(nil), groups: groups)
    while true {
        let page = try await client.getMetadataChanges(query)
        switch page.status {
        case .ok:
            break
        case .behind:
            try await Task.sleep(for: .milliseconds(100))
            continue
        case .expired, .reset:
            query.start = .current(nil)
            continue
        }
        for item in page.items {
            print(item)
        }
        if let token = page.currentPageToken {
            query.start = .current(token)
        } else if let anchor = page.next {
            return .after(anchor)
        } else {
            query.start = .current(nil)
        }
    }
}
```

`expired` means the log no longer holds the history after the cursor, and `reset` means the cursor belongs to another history, for example after the data directory was rebuilt. Either way the mirror rebuilds from current state pages and then follows the changes after the anchor they return. A cursor persists as its `description`, `mc1_` and 59 characters of unpadded Base64url, and `MetadataChangeCursor(text:)` reads it back.

Current pages need the parent groups of every selected group, for example `topics` with `streams`. Keep a rebuilt state private until a change page answers `ok` with `hasMore` false and a `headOp` at or above the last current page's. An invalid query fails with `invalidCommand` before anything is sent. A record of a kind this build does not know arrives as `.unknown(group:kind:body:)` with its codes and raw body, and records carry option values as the read routes return them, never key material.

### Reconnection

If a request hits a dropped connection, the client reconnects and signs in again within
the `requestTimeout` of the request. Only a request that provably never reached the log
goes again: a read, a ping, or a request that the server never admitted. If the server
refuses a request as a stale client, the request fails with `staleClient` (30). The
next call binds the same session again, and signs in only if the server no longer holds it.

In SDK 0.2.0, a replicated write with an unknown outcome fails with `transientNotCommitted`.
Check the server state before retrying. This version does not retain the write for replay.

On the development branch, if the connection of a sent replicated write drops, or an eviction ends its session, the
outcome of the write is unknown. Only a reconnect that binds the same session sends the
write again. If the outcome is still unknown at the deadline, the write fails with
`operationUncertain` (14006), whose `operationID` is the request number of its frame. The
client keeps the write, and every later write of its lane fails with `laneBlocked`
(14007) until `resolveOperation(_:timeout:)` replays the write under the same request
number, or `abandonOperation(_:)` gives it up. The server answers the replay from its
reply cache if the write committed, so the write is never applied twice. A write of a
session that ended fails with `transientNotCommitted` (57), as no replay can reach it. If
a request that was never sent still waits for the reconnect at its deadline, it fails with
`transientNotAccepted`. A caller cancelled after its write went out gets
`CancellationError`, and the client keeps the write as one with an unknown outcome.

The writes in flight and the writes that the client keeps share the limits of
`ClientConfiguration.pendingOperations`, as in the Rust SDK: 256 writes and 64 MiB of
frames by default. A write takes its place before it takes a request number. It waits
for room until its deadline, and then fails with `transientNotAccepted`. A frame larger
than the byte limit fails at once with `invalidSizeBytes` (80). A kept write holds its
place until a resolution, an abandon, or a new session takes it.

If a timeout or an outage leaves the client disconnected, the next call or heartbeat
reconnects it. The reconnect needs credentials to sign in with. It signs in as the caller
last signed in. Before the caller signs in, it uses the configured `autoLogin`. After `logout()` (including a failed logout whose frame may have been written), the client signs out locally and does not sign in by itself. Only the next `login`, or the first
`connect()` after `disconnect()`, ends this. In a cluster, the client signs in, reads the
roster, and moves to the leader. If a node answers that it is not the primary, the client
moves to the next node.

A call made before a `login`, `logout`, or `disconnect` never runs under a session that
opened after it. This holds for every request of the call. A send with balanced or key
partitioning reads the topic first, and a consumer group poll syncs its assignment first.
If the caller signs in or out between two requests of a call, the next request is not
sent. If the outcome of the call is unknown, it fails with `operationUncertain` while the
session that sent it is still bound, and with `transientNotCommitted` once that session
ended. Otherwise it fails with `unauthenticated`.

If the server refuses the credentials for automatic sign-in, `connect()` closes the
connection, sets the state to `.disconnected` and throws that refusal. It does not try
another node. Calls that waited for that automatic sign-in fail with `unauthenticated`
and the reason for the refusal; later calls while disconnected fail with `disconnected`.
Only a successful explicit `login()` enables automatic sign-in again. After a refusal
with automatic reconnection disabled, a later `connect()` connects without signing in;
then sign in with `login()`.

An explicit `login()` supersedes automatic sign-in. A failed explicit attempt, including invalid input or a timeout, also disables automatic sign-in. A disconnect followed by a connect leaves this restriction in place. The client discards any session that Register created for the failed attempt. An older sign-in cannot restore the credentials.

The client publishes `signedIn` after the leader check. Calls that arrive during an explicit sign-in wait within their own deadlines. A refusal to provide the roster alone does not fail sign-in. A lost connection or an expired sign-in deadline can still fail `login()` before it returns.

### Messages

`sendMessages` writes a batch to one partition. The server routes explicit partitions only, so `balanced` (the default) and `messagesKey` are resolved on the client: balanced round-robins over the topic's partitions, and a key is hashed with XXH32 the way every other SDK hashes it. A message without an id gets a random one, written back into the batch, so sending the same batch again after an unknown outcome carries the same ids.

Balanced and keyed sends cache the topic's partition count for 30 seconds. Concurrent
sends on a missing or invalidated entry share one topic lookup; once the 30-second TTL
expires, sends keep using the cached count while one background lookup refreshes it. If
the partition route disagrees with the cached count, the partition disappeared, or its
history changed after topic recreation, the client invalidates the cache and chooses a
partition again once while the write is still safe to retry. A second partition-count
mismatch stops the send with `transientNotAccepted`
(`"the partition count changed during routing"`). Because recreating a topic with a
different partition count can map a `messagesKey` to another partition, per-key ordering
does not span a topic recreation. An explicit `.partition` keeps its id.

`pollMessages` reads one partition with one request, starting where the strategy says, within the limits of `PollOptions`:

```swift
var batch: [IggyMessage] = ["placed"]
try await client.sendMessages(streamID: "orders", topicID: "created", partitioning: .messagesKey("customer-42"), messages: &batch)
let polled = try await client.pollMessages(
    streamID: "orders", topicID: "created", partitionID: 0, consumer: .consumer(1), strategy: .next,
    options: PollOptions(count: 100, maxWait: .seconds(5), commit: .onRead))
for message in polled.messages {
    print(message.offset, message.payloadString)
}
let more = try await client.pollMessages(
    streamID: "orders", topicID: "created", partitionID: 0, consumer: .consumer(1), strategy: polled.continuation)
```

Every poll is deferred (binary command 106). The server answers once `minCount` messages are readable, the next message would pass `maxBytes`, or `maxWait` ran out, and then returns what the partition holds, which can be nothing. `PollOptions()` reads up to 1000 messages and 1 MiB with no wait and `minCount` 1.

The call takes at most its request timeout, `maxWait` plus ten seconds: the route lookup, a reconnect, the wait, the reply and every retry. A first message larger than `maxBytes` comes alone in its own reply. The client refuses options out of range before it sends anything: a `minCount` outside `1...count` with `invalidMessagesCount`, a wait above 600 seconds with `invalidCommand`, a `maxBytes` below 344 with `invalidSizeBytes`.

`commit` is a `CommitPolicy`. `.manual`, the default, stores nothing. `.onRead` makes the server store the offset of the last message of each read as part of the read, in one round trip. While the primary stays up a message is delivered at most once. A failover before the store replicates can deliver the last batch again.

`.auto(_)` stores counted positions on the client and needs a `PartitionReader` or an `IggyConsumer`: a single poll refuses it with `invalidConfiguration`, as it has nothing to count.

Positions are opaque. `polled.continuation` is where the next poll of the same partition starts, and a poll of another partition refuses it with `invalidCommand`. `polled.checkpoint` and `polled.checkpoint(at:)` are the positions after a message, which `storeConsumerPosition(consumer:streamID:topicID:checkpoint:)` stores.

Both carry the partition context the read was served under: the partition's incarnation, which changes when a deleted partition id is reused. The server refuses either with `historyUnavailable` once the partition was recreated, and a consumer-group checkpoint with `consumerGroupPartitionNotOwned` once the partition moved to another member.

To cancel a poll, cancel its task. The client then sends command 108 on the connection of the request. A poll that commits nothing gets no reply, and a reply that still arrives is dropped.

A poll with `.onRead` gets exactly one reply, which the cancelled caller waits for: `CancellationError` when the cancellation won and the server stored nothing, or the messages the server stored before the cancellation arrived. A poll with `.onRead` that lost its reply, to a broken connection or to `disconnect()`, or whose reply arrived after the caller signed in or out, may have stored its offset.

It fails with `fetchProgressUncertain` (14010), whose `operationID` names it, and is not sent again. Every later poll with `.onRead` or `.next` and every offset store or delete of that partition on the same client then fails with `partitionLaneBlocked` (14009) naming the same operation, also after a reconnect and a new session, until `abandonOperation(_:)` takes that operation.

Offset reads still work, so the caller can look at what the server stored before it abandons.

A client keeps at most 64 deferred requests in flight. A request waits for a free slot within its request timeout, and fails with `transientNotAccepted` when none frees up in time. If the server refuses to admit a request with `deferredPollCapacityExceeded`, the client pauses and sends it again within the same timeout.

### Partition reader

`PartitionReader` reads the partitions of one topic in batches. A standalone consumer reads the partitions it names, and a consumer group member reads the partitions the server assigns to it: the reader joins the group, creating it when it is missing and named by name, joins again after a lost membership, and leaves it in `close()`.

```swift
let reader = try await client.reader(
    streamID: "orders", topicID: "created", consumer: .group("billing"),
    configuration: ReaderConfiguration(options: PollOptions(count: 100, maxWait: .seconds(5), commit: .auto(.default))))
for try await batch in reader {
    print(batch.partitionID, batch.messages.count)
}
```

The reader groups its partitions by their primary and reads each group with one request, which the server holds until a message arrives or the wait runs out. A moved primary, a rebalance and a lost connection are repaired inside, so a caller never groups partitions or handles `notPrimary`.

The reader looks up the primaries beside its reads, also while batches wait for `next()`. After a good lookup, a failed one keeps the last groups. The reads go on with them, and the reader looks up again after `retryInterval`. Unless its refusal is transient, a failed lookup is thrown once as a `ReadError` without a partition. A partition refused as not primary waits for the next good lookup.

A group member syncs its assignment beside its reads in the same way. After a good sync, a sync that fails or gets no reply keeps the last assignment, and the reads go on under it.

The partitions that a read served go last in the next read of their group, so a backlog does not starve the other partitions. The partitions whose last read ended before their head are spread over the free requests of the reader, each share in a fetch of its own with the full `count` and `maxBytes`, while the quiet partitions of a group share one fetch that may wait.

`next()` returns a batch of one partition, never empty, in offset order within one generation of the partition: from its first read, from each `seek(partitionID:to:)`, and from each new assignment. The default wait of a reader is five seconds. With a zero `maxWait`, a partition that a read found empty waits `retryInterval` before it is read again.

- `.manual`: `commit(_:)` stores a checkpoint that the reader delivered.
- `.onRead`: the server stores each read, and the reader reads only when `next()` waits with nothing queued, so it stores nothing while the application does not ask. It then fills its free requests: the quiet partitions of a group share one fetch that may wait, and the backlogged ones take a committing fetch each beside it, with the full `count` and `maxBytes`.
  A partition that leaves the assignment still hands over the reads that the server stored for it. `close()` does not move the offset of a partition that left. So the group loses its batches that `next()` did not return before `close()`.
  A crash, or a reader that stops without `close()`, loses the batches that the server stored before the application took them: up to the replies of 32 requests. `.manual` and `.auto` store offsets after delivery instead.

  The `start` of the configuration applies only to a partition without a stored offset. A partition with one resumes after it. A seek moves the stored offset. The reader reads a timestamp or `.last` position first without a commit. Then it reads on from the first message of that read, so `.last` delivers the last `count` messages.

  `close()` moves the offset of each partition back to the last batch delivered. A partition that delivered nothing moves before the first message it read. At offset zero, if a stored offset exists, the close deletes it. It cancels the committing reads in flight first, and each waits for its one reply, so a parked read ends the close in about a round trip.

  A read that lost its reply, or a section whose error leaves the outcome unknown, may have stored messages that never arrived. The reader abandons that read and reads its partitions again after `retryInterval`: the next reply then starts past those messages, and the reader reads that gap again without a commit and delivers it first.

  A forward jump without such a lost read is a store of the application or of another session, and the reader delivers from there. When the partition moved to another member before the gap was read, `next()` first throws `fetchProgressUncertain`, whose `lost` holds the first and the last offset of the range. Then it returns the batch after the gap. If the history no longer holds the gap or its start, for example after retention, the reader does the same with the missing range.

  When `historyUnavailable` stops the partition during the gap read, the reader first reports the rest of the gap the same way. Then `next()` returns the batch after the gap, and only then it throws the error that stopped the partition.

  A seek to an offset above zero stores the offset before it first, once the committing read of the partition in flight ended, so a restart resumes at the sought offset. If a stored offset exists, a seek to offset zero or to `.first` deletes it instead. A seek to a timestamp first reads the message at the timestamp without a commit, then works as a seek to its offset. Without such a message it stores nothing. A read never moves the stored offset back.

  No committing read of the partition starts while the seek runs. A refused read, store, lookup or delete fails the seek and moves nothing. A store or delete refused as not owned goes once more, as described for `consumerGroupPartitionNotOwned` below. A store or delete with an unknown outcome also fails the seek. If that write moved the stored offset forward, the next read reads the skipped messages again. After such a delete, the partition reads on after the deleted offset.
  Unless a later message was delivered, `close()` stores that offset again. A partition whose start found no stored offset, and that delivered nothing, gets no stored offset again at the close. A store with an unknown outcome can move the stored offset back. Until a new batch arrives, `close()` then stores the offset from before that store. For a group member, an unknown outcome that ends after a new session, or after the partition left the assignment, changes nothing.

  A seek cancelled before its first store or delete moves nothing. A seek cancelled after that throws `CancellationError` at once. The seek still finishes, and it moves on success. The reader then logs a failure as a warning. A later seek and `close()` wait for it.
  A seek fails with `invalidCommand` if the reader starts to close before the seek or the partition leaves the assignment while the seek waits. Every seek under `.onRead` waits for committing reads of the current assignment and earlier seeks of that partition.

  If the server stored messages that the reader did not deliver, a seek to `.next` stores the last delivered offset. For example, after delivery through 5, the reader stores 5 and resumes at 6. If it delivered nothing, it restores the offset before the start or deletes the stored offset for a start at zero. With nothing to restore, `.next` stores nothing. A seek to `.last` or to a timestamp without a matching message also stores nothing.

  If the reader finds before the write that another group member advanced the stored offset, a seek to `.next` continues after that offset and stores nothing. It keeps the messages that the server stored for this reader before that progress, and `next()` returns them first. If the reader finds this during a seek to another position, the seek throws `consumerGroupPartitionNotOwned` and moves nothing. The caller can then seek again.

  A partition that a lost read of another caller on the same client blocks reports `partitionLaneBlocked` once and reads again after that operation was abandoned.

- `.auto(AutoCommit(interval:every:after:))`: the reader counts a batch when `next()` returns it (`.delivery`), when the next one is asked for or the reader closes (`.processing`), or when the application calls `mark(_:)` (`.marked`), and stores the latest counted position of each partition at the interval, on the event of `every` (`.message`, `.messages(n)` counted per partition, `.batch`), before a rebalance takes a partition away, and in `close()`.

  `AutoCommit.default` stores every 10,000 messages or 5 seconds after `.processing`. A store only moves forward, and a position of an older generation is dropped.

A failed read throws a `ReadError` with the partition and the `IggyError`. Check `stopsPartition` before a seek. A record that fails to decode can stop an assigned partition. The error then includes the offset, the record and a `skip` continuation when available. A missing history (`historyUnavailable`) or a permanent tiered storage failure (`tieredReadFailed`) also stops the partition until a seek.

If a partition leaves the assignment after a committing read, the reader delivers any valid prefix of the reply and reports the known lost offsets in `ReadError.lost`. A lost range needs no seek. The reader can continue with the other partitions.

A read refused with `consumerGroupPartitionNotOwned` triggers an assignment sync. The reader retries after `retryInterval` and doubles the delay for each consecutive refusal, up to 32 times the interval. After six refusals, `next()` reports one error for that partition and the count starts again. Rejoining the group or starting a new session also resets the count.

A partition can leave a member and return between syncs. After a session change or an ownership refusal, the reader compares the stored offset with its starting point, confirmed stores and possible results of unresolved operations. If another member advanced the offset, the reader discards stale checkpoints and resumes from that progress. An offset alone cannot distinguish another member's store from a lost read that could have stored the same offset.

A store or delete refused as not owned can retry once. The reader first checks the assignment, reads the installed owner without a commit and checks the stored offset. It retries only when the assignment, history and offset still match. If another member made progress, the reader discards obsolete automatic stores and close rewinds.

An explicit `commit` of a checkpoint from before that progress throws `consumerGroupPartitionNotOwned`. If a new session starts during that check, the `commit` throws the same error, and the caller can commit the checkpoint again. A refused explicit write can return the ownership error.

Once a read identifies the installed owner, writes carry that generation so a later move makes the server refuse them. Until then, a verified write after a session change can name owner generation zero with the latest metadata operation.

While a transient refusal or `notPrimary` answers that read, the reader reads again after `retryInterval`. A cancel of the caller of the write ends that retry, and so does the start of `close()`. Then the write fails with the refusal, and the answer of a read in flight at that end sends no write. So `close()` waits for a `commit(_:)` no longer than one request in flight.
The same rule holds for a seek write and an `.auto` store in the background. If no caller waits for such a failure, the reader logs it.

The writes of `close()` itself retry that read too. The close belongs to the caller that started it. If that caller is cancelled, the reader stops each such retry at once. No such read starts after the cancel, and the write fails with its refusal. A read in flight at the cancel ends within the request timeout of the reader options, and its answer sends no write.
The close deadline ends that retry in the same way, 10 seconds after the start of the close.
The close still sends once each of its offset writes and lookups that it did not send yet, and then the leave. So a close that starts in a cancelled task also sends its writes and the leave.

Each offset write and lookup ends within 30 seconds, a fixed limit that includes each resend after a transient refusal. The close sends them one after another. So during an outage it can take about 30 seconds for each partition with a pending store. The leave first waits for a join in flight, which sends up to three requests. So the leave can take up to four times the client `requestTimeout`. The close ends after the last request.

A later caller of `close()` waits for the same close and gets its result. A cancel of a later caller cancels nothing. `IggyConsumer` cancels the close at `offsetDrainTimeout`.

### Consumer groups

`joinConsumerGroup`, `leaveConsumerGroup`, `createConsumerGroup` and `getConsumerGroup` manage groups directly, but reading a group goes through a `PartitionReader` or an `IggyConsumer` that names `.group(id)`, which joins on its own. Membership belongs to the session. A reconnect resumes the session and keeps it.
If the outcome of the join of a new reader, or of the group create before it, is unknown, building the reader fails with `operationUncertain`. As in the Rust SDK, the reader abandons that request at once, so the next build starts over. A join that landed keeps the member in the group until the session ends. The close abandons a leave with an unknown outcome in the same way, so it blocks no later metadata write of the client.

When the server no longer holds the session, the client signs in under a new one and the reader joins again. In a cluster, reads and offset writes go to the partition's primary over a second connection bound to the same session, and the heartbeat syncs every joined group.

### Producer

`IggyProducer` appends to one topic. `initialize()` creates the stream and topic when
they are named and missing, then a send either writes from the calling task (`direct`,
the default) or queues the batch for a background worker (`background`):

```swift
let producer = try client.producer(streamID: "orders", topicID: "created")
try await producer.initialize()
let response = try await producer.send(["placed", "paid"])

let background = try client.producer(
    streamID: "orders", topicID: "created",
    configuration: ProducerConfiguration(mode: .background(BackgroundSendOptions(lingerTime: .milliseconds(5)))))
try await background.initialize()
try await background.send(["queued"])
await background.shutdown()
```

A direct send splits the batch at `batchLength`, the server's 64 MiB frame limit or a timestamp span above `UInt32.max` microseconds. It returns the confirmations in order. A failure during the send, including cancellation, throws `ProducerSendError` with the confirmations so far and the unconfirmed tail.

A background send rejects an invalid key with `invalidKeyValueLength` or an excessive timestamp span with `invalidMessageTimestampDelta` before it queues anything. Configuring a producer with a `.messagesKey` outside 1 to 255 bytes also throws `invalidKeyValueLength` when building the producer. It queues an accepted batch as one request and reports later write failures to `errorHandler`.

Calling `shutdown()` stops a direct send before its next write, including a first
request that waits for topic discovery, linger or a retry. The in-flight direct send
throws `ProducerSendError` with `cause` set to `producerClosed` (a send started after
`shutdown()` throws a plain `IggyError` with `producerClosed`). An earlier request can
still finish or need resolution. A stream or topic creation that `initialize()` already
sent can also finish. A background producer drains its queue during shutdown. A resend
from `errorHandler` during that drain fails with `producerClosed`.

The producer retries only a request the server refused to admit or that found no
connection, since a retry is a new request: anything that may have committed, such as
`operationUncertain`, `transientNotCommitted` or `disconnected`, is left to the caller, and the server does
not deduplicate a resend. Resend a failed tail only when its `cause` proves the first
request never committed; `ProducerSendError` lists those causes. The Rust producer has
since handed these retries to its client's operation lanes. The Swift client keeps a send
with an unknown outcome in its lane, but the producer does not resolve it by itself:
`resolveOperation(_:timeout:)` of the client does.

A send belongs to the session it started in. Once the caller signs in or out, what it
has not written yet, a background batch still queued, or a retry still waiting, fails
with `unauthenticated` instead of going under the new session, and a queued batch is
never merged with one from another session.

With the default ordered sharding, the sends to one stream and topic identifier are
written in order. A topic addressed by name and by numeric id counts as two, and a
failed request does not hold back the ones after it, so a resend from `errorHandler`
lands behind them.

### Consumer

`IggyConsumer` reads one topic through one `PartitionReader` and hands its messages over one at a time. A standalone consumer reads the partitions it names, and a member of a consumer group reads the partitions the server assigns, joining the group in `initialize()`:

```swift
let consumer = try client.consumerGroup(
    name: "billing", streamID: "orders", topicID: "created",
    configuration: ConsumerConfiguration(pollOptions: PollOptions(maxWait: .seconds(5), commit: .auto(.default))))
try await consumer.initialize()
for try await received in consumer {
    print(received.partitionID, received.message.offset, received.message.payloadString)
}
```

`pollOptions` sets the limits of each read and the `CommitPolicy`, `.manual` by default. Under `.manual`, `commit(received.checkpoint)` stores a message. Under `.auto`, a message counts when it is handed over (`.delivery`), once the next one is asked for or the consumer shuts down (`.processing`), or once it is marked with `mark(_:)` (`.marked`). `consumeMessages(_:)` counts a message under `.processing` after its handler returned.

A handler that throws leaves its message uncounted and ends `consumeMessages(_:)` with its error, so the message is read again by the next run. Under the other policies a handler that throws is logged and reading goes on.

`pollingStrategy` says where a partition without a position starts. With `.onRead` it applies only to a partition without a stored offset, and a partition with one resumes after it. A failed read is thrown as a `ReadError` and leaves the consumer usable: a caller of `next()` can call it again, and `consumeMessages(_:)` logs it and keeps reading.

`consumeMessages(_:)` ends with the error once the client cannot come back on its own, and for a message that does not decode, `historyUnavailable` or `tieredReadFailed`, which stop the partition until a seek. A lost range (`ReadError.lost`, error 14010) ends `consumeMessages(_:)` with that error. A new call reads on.

It also ends with `partitionLaneBlocked` under `.onRead`: a lost committing read of another caller blocks the partition until `abandonOperation(_:)` takes that operation, after which the reader reads it again by itself. Without `allowReplay` a message at or below the last one handed over from the same partition history is skipped, unless `seek(partitionID:to:)` moved the partition back.

Consumer shutdown interrupts initialization retries and stops new group creates and joins. It lets an outstanding group write finish. It waits for active `consumeMessages(_:)` handlers within `offsetDrainTimeout`.

Under `.processing`, the handler must return successfully before the final flush for its message to count. A handler that calls `shutdown()` from the handler task or tasks it creates (not detached tasks) does not wait for itself, so its message can replay. Once the handlers finish or the timeout expires, `commit(_:)` and `mark(_:)` on `IggyConsumer` fail with `invalidCommand`.

Closing the reader stores the counted positions under `.auto`, rewinds undelivered messages under `.onRead` and leaves the group. If the drain deadline expires, the consumer cancels the close, waits for it to end and logs any late error.

After that, `shutdown()` can wait up to 30 seconds for each offset write and lookup in flight or not sent yet. It can also wait up to the request timeout of `pollOptions` for each read in flight. The leave first waits for a join in flight, which sends up to three requests. So the leave can take up to four times the client `requestTimeout`.

Unlike the Rust consumer this one has no encryptor, and it does not resolve a group create, join or leave whose reply was lost: it abandons that write, and the next build joins again. A store of a partition waits for a read in flight that reads or moves the stored offset of that partition. No such read starts while the store waits. Then the store waits for the send of the partition in flight. While the client keeps a send of the partition with an unknown outcome, the store fails with `laneBlocked`.

### Geo consumer

`geoConsumerGroup` builds an `IggyGeoConsumer`, which reads a [geo topic](https://github.com/apache/iggy/blob/master/core/server/docs/GEO_TOPICS.md#consumers) and its shadow topics as one consumer. Each topic has its own group of the same name, with its own offsets. A received message names its `origin`, and a `GeoReadError` the origin and the stream of the topic that failed:

```swift
let consumer = try client.geoConsumerGroup(name: "billing", streamID: "orders", topicID: "payments")
try await consumer.initialize()
for try await received in consumer {
    print(received.origin, received.message.payloadString)
    try await consumer.commit(received.checkpoint)
}
```

A thrown `GeoReadError` leaves the consumer usable: call `next()` again. `shutdown()` waits for any in-flight `next()` hand-over within `offsetDrainTimeout`, forgets its topics, and leaves the group of each topic. Commit any outstanding message before shutdown.

### Raw requests

`sendRawRequest(code:payload:)` sends a command code with an encoded payload and returns the raw reply body. `sendRawRequest(code:payload:replica:)` sends it to one node of a cluster, named by the replica id that cluster metadata returns.

A raw deferred poll (106) takes the route and the limits of a typed poll. A raw fetch (109) goes to the primary of its first target and keeps the fences and the target limits of its payload. If its payload does not decode or its options are out of range, it fails with `invalidCommand`. A raw cancellation (108) fails with `invalidCommand`: cancel the task of the deferred request instead.

Each node answers non-replicated commands such as `GetStats` from its own state, so this reads the state of that node. Replicated commands, polls, deferred polls, fetches, cancellations, consumer-offset reads and session-control codes fail with `invalidCommand` before anything is sent. An id that cluster metadata does not name fails with `invalidIdentifier`. An unreachable node is retried until the request timeout, and `notPrimary` is returned rather than sent to another node.

### Errors

Every client operation throws `IggyError`, a value carrying the typed `code`
(`IggyErrorCode`, one case per server error code), the raw wire code, and optional
context. An error of a read carries the `partitionID` it names. A cancelled task gets `CancellationError`. A direct producer send is the
exception: a failure while sending, cancellation included, throws `ProducerSendError`,
carrying the `IggyError` as `cause`, the confirmations so far, and the unconfirmed
`failed` tail. A send refused before it starts, such as with `producerClosed` after
`shutdown()`, throws a plain `IggyError`:

```swift
func handle(_ error: IggyError) {
    switch error.code {
    case .streamNameNotFound:
        print("create the stream first")
    default:
        print("iggy failed: \(error)")
    }
}
```

These codes tell what happened to a request that did not complete:

- `transientNotAccepted` (58): the server did not admit the request, so a retry is
  safe.
- `freeSpaceReserveReached` (4109): the free space on the data disk of the partition
  primary would fall below `[node] free_space_reserve` once the batch is written,
  and the partition committed nothing of it. The client already sent the request
  again until its request timeout. A retry is safe, and it succeeds once the space
  returns. A topic in the `geo` mode stores the batch in the object store before
  the reserve check, so an origin recovery with `[geo] recover_unproven` can take
  back the refused batch and its retry.
- `operationUncertain` (14006): the outcome of a write is unknown, and the client keeps
  the write. Its lane refuses later writes with `laneBlocked` (14007) until
  `resolveOperation(_:timeout:)` or `abandonOperation(_:)` takes the operation.
- `transientNotCommitted` (57): the outcome is unknown, the server possibly applied the
  write, and the client keeps nothing of it, as for a write of a session that ended or an
  offset store. Read the state before you write it again. An offset store or delete waits
  for the sends of its partition, and fails with `laneBlocked` while the client keeps one.
- `fetchProgressUncertain` (14010): a poll or fetch with `.onRead` lost its reply, so the
  server may have stored its offset. Its partition is blocked with
  `partitionLaneBlocked` (14009) until `abandonOperation(_:)` takes the operation.
- `unauthenticated` (40): the request needs a session. Sign in, then retry.

A lost reply followed by session end remains uncertain, including after account
reactivation or a new login. No resolution reaches a write of a session that ended, so
a fresh send can duplicate the earlier write. See the server's
[session and revocation policy](https://github.com/apache/iggy/blob/master/core/server/README.md#sessions-and-retry-receipts).

Each node counts the messages in its stream, topic and system stats. After a
successful send, a node that is not the partition primary shows the new count
only after the next prepare or commit broadcast. When no other write follows,
this delay is at most `cluster.commit_busy_heartbeat_interval` (500 ms by default).
See [metadata freshness and counters](https://github.com/apache/iggy/blob/master/core/server/README.md#metadata-freshness-and-counters).

## Testing

Run the development commands below in `apache/iggy`. The server, Rust fixture generator
dependencies and conformance tests live there. The mirror can run `swift test` from its root.

```bash
cd foreign/swift
swift test
```

The client tests run against an in-process server that speaks the consensus framing
and is scripted per test, so they need no running `iggy-server`.

The end-to-end suite runs against a server at the address in `IGGY_TCP_ADDRESS` and
skips when that variable is unset. Start one from the repository root:

```bash
cargo build --bin iggy-server
IGGY_PATH=/tmp/iggy-swift IGGY_ROOT_USERNAME=iggy IGGY_ROOT_PASSWORD=iggy \
IGGY_ENCRYPTION_ENABLED=true IGGY_ENCRYPTION_KEY=/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE= \
target/debug/iggy-server
```

The resource options scenarios need encryption enabled, so a stream created without a key gets one the server generates.

Then, from `foreign/swift`:

```bash
IGGY_TCP_ADDRESS=127.0.0.1:8090 swift test --filter IggyE2ETests
```

Add `IGGY_TCP_TLS_ENABLED=true` to run it against a server started with
`IGGY_TCP_TLS_ENABLED=true` and the certificate pair in `core/certs`.

The hash, error-code, model, request, reply, and consensus header tests compare against
`Tests/IggyTests/Fixtures/golden.json`, a fixture dumped from the Rust protocol crates. Regenerate it after a protocol change, from
`foreign/swift`, and commit the result; CI fails when the checked-in copy is stale:

```bash
cargo run --manifest-path Tools/golden-vectors/Cargo.toml -- Tests/IggyTests/Fixtures/golden.json
```

The resource options tests compare against `Tests/IggyTests/Fixtures/resource_options.json`, the fixture every SDK shares, generated by `core/common/examples/resource_options_fixtures.rs`. Never edit the copy. The metadata changes tests do the same with `Tests/IggyTests/Fixtures/metadata_changes.json`, generated by `core/common/examples/metadata_changes_fixtures.rs`. The list page tests do the same with `Tests/IggyTests/Fixtures/list_pages.json`, generated by `core/common/examples/list_pages_fixtures.rs`.

The metadata changes scenario that churns the change log past its capacity runs only when `IGGY_METADATA_CHANGE_LOG_RESOURCE_CAPACITY` is set for both the server and the test run, for example to 64.

The shared corpus in `conformance/tests` runs through the agent in
`conformance/agents/swift`. The run script starts binaries that it does not build, so build them
first from the repository root:

```bash
cargo build --bin iggy-server --bin iggy --bin iggy-conformance
scripts/run-conformance-tests.sh swift
```

On macOS, the cluster tests also need a loopback alias for the proxy host. See
[Run the suite](https://github.com/apache/iggy/blob/master/conformance/README.md#run-the-suite) for both steps. The examples run with
`scripts/run-examples-from-readme.sh --language swift`.

## Contributing

Format the sources with the toolchain's formatter before opening a pull request; CI runs it
in lint mode and builds with warnings as errors:

```bash
swift format format --in-place --recursive Sources Tests Package.swift
swift format lint --strict --recursive Sources Tests Package.swift
swift build -Xswiftc -warnings-as-errors
```

To check the examples, run this command from the root of `apache/iggy`.

```bash
swift format lint --strict --recursive --configuration foreign/swift/.swift-format \
  examples/swift/getting-started/Sources examples/swift/getting-started/Package.swift
```

### Releasing

Run `scripts/bump-version.sh sdk-swift` in `apache/iggy` to update `IggyVersion.sdkVersion`
and regenerate its golden vectors. Use `--edge` for the next snapshot, `--patch --edge`
for the first snapshot after a stable release, or `--strip-edge` to prepare a vote.

The [mirror](https://github.com/apache/iggy-swift-sdk/actions/workflows/mirror.yml)
checks `master` every 15 minutes. It tags the first SDK snapshot for each new
`X.Y.Z-edge.N` version as `vX.Y.Z-edge.N`. Later commits with the same version
advance `main` without moving the tag.

Stable releases require PMC approval of the source archive, including `foreign/swift/Package.swift`.
The release manager verifies the vote and publishes the signed source release.
The workflow checks the source and version but cannot verify the vote.

1. Open [Publish](https://github.com/apache/iggy-swift-sdk/actions/workflows/publish.yml)
   in `apache/iggy-swift-sdk` and select `main`.
2. Enter the full approved `apache/iggy` commit SHA and version `X.Y.Z` without a `v` prefix.
3. Run with `dry_run=true` to validate the commit and build the package.
4. Repeat with the same inputs and `dry_run=false` to create `vX.Y.Z` in the mirror.
