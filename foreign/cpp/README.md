<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-darkbg.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg">
    <img alt="Apache Iggy" src="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg" width="320">
  </picture>
</div>

# Iggy C++ Client

C++ client for [Apache Iggy](https://iggy.apache.org) message streaming.

Bazel uses the Cargo and Rust toolchain provisioned by `rules_rust`. The Rust bridge builds locally into a separate target directory in the Bazel output tree. Use the Bazel version pinned in `.bazelversion` with a compatible Java runtime (Java 21 or newer for Bazel 9.3.1).

Build commands

```bash
# Build library
bazel build //:iggy-cpp

# C++ and Rust unit tests
bazel test //:unit

# Low-level integration tests (require a running server)
bazel test //:e2e
```

The E2E suite expects a local server on the default ports with encryption enabled, because the resource options cases and the keyed metadata change cases create streams with their own keys and expect a server-generated key for keyless streams. Start it with `IGGY_ENCRYPTION_ENABLED=true` and `IGGY_ENCRYPTION_KEY` set to a base64 encoded 32-byte key, for example `IGGY_ENCRYPTION_ENABLED=true IGGY_ENCRYPTION_KEY=$(head -c 32 /dev/urandom | base64) cargo run --bin iggy-server -- --with-default-root-credentials`.

Receipt access follows the server's [session and revocation policy](../../core/server/README.md#sessions-and-retry-receipts).
An unresolved operation cannot recover its receipt after its original session
ends, even after a new login or account reactivation. A fresh send can duplicate
that operation.

Each node counts the messages in its stream, topic and system stats. After a
successful send, a node that is not the partition primary shows the new count
only after the next prepare or commit broadcast. When no other write follows,
this delay is at most `cluster.commit_busy_heartbeat_interval` (500 ms by default).
See [metadata freshness and counters](../../core/server/README.md#metadata-freshness-and-counters).

## Resource options

Streams, topics and users take typed create and update options. Unset settings use the server default on create and keep their stored value on update. `SetRawEntries()` and `RawReset()` name keys newer than this SDK build and leave the decision to the server. `DescribeOptions(OptionsScope)` serves each scope's catalog. A topic update can change `MessageExpiry`, `MaxTopicSize`, `LocalRetentionAge` and `LocalRetentionSize`, reset each of them, and turn `TieredStorage` on, never off.

A geo topic also takes six durations, each a `std::chrono::microseconds` that overrides the server
setting of the same name on every node: `SetFreshUploadInterval`, `SetConsumerOffsetUploadInterval`,
`SetPositionsPublishInterval`, `SetTombstoneGrace`, `SetPositionsResumeTimeout` and
`SetLongTermRewriteMaxInterval`. Zero is a value and is sent as zero. A normal topic refuses them
with `invalid_option_value`. An update can set them on a geo topic, where it changes only these and
the read cache settings below, and cannot reset them. `Topic` and `TopicDetails` read each one back.
If the topic leaves a duration to the server setting, its getter returns `std::nullopt`.

Any topic also takes two byte sizes, each a `std::uint64_t` that overrides the `[tiered_storage]`
server setting of the same name on every node. `SetReadCacheSize` sets the memory each node keeps
for what the topic's reads fetch from the object store, divided between its partitions.
`SetReadAhead` sets the most bytes that readahead fetches in front of a sequential reader. Zero is a
value that turns each one off and is sent as zero. Otherwise the read cache size is at least
512 KiB and the readahead at least 128 KiB. An update can change them on any topic, geo included,
but cannot reset them. `Topic` and `TopicDetails` read each one back, and return `std::nullopt`
when the topic leaves it to the server setting.

```cpp
const std::string key_base64 = LoadStreamKey();
const auto stream = client.CreateStream("payments", iggy::StreamCreateOptions().SetEncryptionKeyBase64(key_base64));
const bool same_key = stream.EncryptionKeyFingerprint() == iggy::EncryptionKeyFingerprint(key_base64);

const auto stream_id = iggy::Identifier::Numeric(stream.Id());
const auto topic     = client.CreateTopic(stream_id, "orders",
                                          iggy::TopicCreateOptions()
                                              .SetPartitionsCount(3)
                                              .SetDurability(iggy::Durability::Persisted)
                                              .SetPartitionResizePolicy(iggy::PartitionResizePolicy::Fixed));
client.UpdateTopic(stream_id, iggy::Identifier::Numeric(topic.Id()),
                   iggy::TopicUpdateOptions()
                       .SetMessageExpiry(iggy::Expiry::Duration(3600000000))
                       .Reset(iggy::TopicOptionKey::MaxTopicSize));
```

A stream key must be 32 random bytes, never derived from a password, because reads expose its fingerprint. It travels inside the create request, so protecting it in transit with TLS is the caller's job. The server stores it wrapped and never returns it. Reads report only its source and fingerprints. Without a key, a server with encryption enabled generates one for the stream. An invalid key is refused before anything is sent.

Binary mutations retain an uncertain operation until it is resolved or abandoned. `IggyException::OperationId()` carries an exact `std::uint64_t` for `operation_uncertain`, `lane_blocked`, `operation_not_retained`, `partition_lane_blocked`, and `fetch_progress_uncertain`. `IggyException::BlockedPartitionId()` names the partition of a `partition_lane_blocked` error. Keep using the same client to recover:

```cpp
try {
    client.CreateStream("events");
} catch (const iggy::IggyException &error) {
    if (error.Kind() == "operation_uncertain" && error.OperationId()) {
        client.ResolveOperation(*error.OperationId(), std::chrono::seconds(30));
    } else {
        throw;
    }
}
```

`ResolveOperation` retries the retained identity and proves a successful commit
without returning the original response payload. A proved committed business
rejection throws its original error. Both outcomes release the retained operation
and its lane. An `operation_uncertain` result remains retained.
`AbandonOperation` releases local state without undoing or determining the server
result. `operation_not_retained` does not prove noncommit, so submitting the old
payload again can duplicate work. A `lane_blocked` ID belongs to an earlier call;
resolve it before submitting the new request again. Polls are never replayed.

If a `CommitPolicy::OnRead` poll loses its reply, including during `Disconnect()`, it fails with `fetch_progress_uncertain`. Later committing polls and offset stores or deletes on that partition fail with `partition_lane_blocked` even across reconnects and session changes. A definitive late binary reply or `AbandonOperation()` releases the block. If the reply arrived first, `AbandonOperation()` throws `operation_not_retained`.

`Disconnect()` and session reset discard retained mutations without settling
their outcomes. Reconnecting cannot recover those discarded operations.
The client keeps the proved outcomes of its last `max_operations` replays, also
across a session reset. A later `ResolveOperation` of a proved operation returns
the same outcome without a request.
TCP, QUIC, and WebSocket support `ResolveOperation` and `AbandonOperation`.
HTTP reports `feature_unavailable` for `ResolveOperation`, and its
`AbandonOperation` releases only the poll operations of `fetch_progress_uncertain`.

`IggyBlockingClient::LoginWithPersonalAccessToken` signs a connected client in with a personal access token, as `Login` does with a password. It returns the identity of the owner of the token. `Builder::WithPersonalAccessToken` instead signs in with the token at each `Connect`.

Over TCP, QUIC and WebSocket, a token or a password that the server rejects in `LoginWithPersonalAccessToken` or `Login` also stops the automatic login. A reconnect or another `Connect` then leaves the client signed out, also with credentials from the `Builder` or the connection string. Call `Login` or `LoginWithPersonalAccessToken` again to sign in.

The blocking wrapper populates `IggyException::Code()` and `Kind()` for a Rust SDK
error from every method that sends a request, from `PendingPoll::Wait`, and from
the calls of `PartitionReader` and `IggyConsumer`.

An empty payload is valid. A poll reply that does not decode reports code 4021 (`cannot_read_message_payload`) instead of 4025, and no call reports 4024 or 4025.

C++ and bridge-local argument errors leave `Code()` and `OperationId()` empty and `Kind()` empty. `GetMetadataChanges` and the page methods are the exception: they report every invalid query as `invalid_command`, including one the bridge refuses.

Direct generated-bridge callers pass a local `iggy::ffi::ErrorInfo` as the last argument to each call of `Client` that sends a request, and to the metadata change functions. `start_poll_messages` takes none, because its poll reports its error through `PendingPoll::wait`.
It is reset at entry and populated only when the Rust SDK returns an `IggyError`. Bridge-local argument errors leave it empty, except in the metadata change functions, which record invalid input as `invalid_command`. The page functions record an invalid query as `invalid_command` too.

`send_binary_request_to_replica(code, payload, replica_id, error_info)` sends a raw command to one node of a cluster, named by the replica id that cluster metadata returns.

Each node answers non-replicated commands such as `GetStats` from its own state, so this reads the state of that node. Replicated commands, polls, consumer-offset reads and session-control codes fail with `invalid_command` before anything is sent. An id that cluster metadata does not name fails with `invalid_identifier`. An unreachable node is retried until the request timeout, and `not_primary` is returned rather than sent to another node.

Inspect `kind`, `code`, and, when `has_operation_id` is true, `operation_id`. Use separate values for concurrent calls. Error state is never stored globally or on the client.

The `IggyException(const std::string &, const ffi::ErrorInfo &)` constructor is private. Only the SDK builds an exception with a code. Other code builds an `IggyException` from its message.

Concurrent calls on one client are safe. Moving, assigning, or destroying the
client while any call is in progress is undefined behavior.

`IggyBlockingClient::GetConnectionInfo` returns the transport of the client and the address of the metadata primary that it knows, without a request.
Over TCP, QUIC and WebSocket the address is the endpoint of the metadata primary as soon as a cluster roster names it, also before the client has an open link to that node.
So a client of a follower reports the primary once it read the roster, whether or not it reaches the primary.
Before the client knows the primary, the address is the endpoint of the first link that answered `Connect`, and without one the configured address.
Over HTTP it is the URL of the API.

`IggyBlockingClient::PollMessages` takes the consumer first and reads one batch of one partition for a `PollingStrategy` and `PollOptions`. Its overload that takes a `Continuation` reads on after a batch. Set the count and commit policy with `PollOptions::SetCount` and `SetCommit`. A default `PollOptions` reads up to 1000 messages and 1 MiB and does not wait. A continuation belongs to the partition of its batch.

`PolledMessages::Checkpoint()` and `CheckpointAt(index)` name the position after a delivered message. Pass one to `StoreConsumerPosition` to store it, or to `DeleteConsumerPosition` to delete the stored offset of its partition. Only a polled batch or a read error makes a `Checkpoint` or a `Continuation`, so a caller cannot change the partition context that they keep.

**Breaking change:** `IggyMessagePolled::Payload()` now returns a non-owning zero-copy
`std::span<const std::uint8_t>` instead of `const std::vector<std::uint8_t> &`. Callers that bind
it to a `std::vector`, compare with `==`, or call `.at()` must update, and
`auto p = client.PollMessages(...).Messages()[0].Payload();` now yields a dangling span where
`auto` previously copied the vector. Use `IggyMessagePolled::PayloadCopy()` when you need an owned
`std::vector<std::uint8_t>`. Because each `IggyMessagePolled` (and consumer `ReceivedMessage`)
holds shared ownership of the entire backing poll batch reply (and over IPC, its iceoryx2 chunk),
applications that retain individual messages should copy payloads with `PayloadCopy()` instead of
keeping the message object alive.

`PollOptions::SetCommit` says when offsets are stored: `CommitPolicy::Manual` (the default) stores nothing, `CommitPolicy::OnRead` makes the server store the offset of each read, and `CommitPolicy::Auto` makes a reader store the latest counted position as its `AutoCommit` says. `SetAutoCommit` sets `Auto` with an interval, a `CommitEvery` event and a `CommitAfter` point. A default `AutoCommit` stores every 10,000 messages or every 5 s, after processing. A one-shot poll refuses `Auto`.

```cpp
auto reader = client.Reader(iggy::Consumer::Single(iggy::Identifier::Numeric(1)), stream, topic,
                            iggy::ReaderOptions().SetPartitions({0}).SetPollOptions(
                                iggy::PollOptions().SetAutoCommit(iggy::AutoCommit())));
while (auto batch = reader.Next(std::chrono::seconds(1))) {
    for (const auto &message : batch->Messages()) {
        process(message);
    }
}
reader.Close();
```

`IggyBlockingClient::Reader` builds a `PartitionReader` with routing and prefetch:

- `Next` waits up to its timeout and returns `std::nullopt` when the time runs out. Under
  `CommitPolicy::OnRead`, a zero timeout checks for a ready batch without clearing demand so a
  read it starts can arrive on a later call; a positive timeout stops new reads until the next
  call and, on binary transports, cancels parked committing reads on the server (very short
  positive timeouts may expire before the worker starts a read). Over HTTP there is no
  server-side cancel frame, so a parked `OnRead` request already sent can still advance the
  stored offset and deliver its late batch on a later read.
- `Commit` stores a checkpoint that the reader delivered, without waiting behind `Next` or `Seek`. If a store ends with an unknown outcome, the reader abandons the operation on the client and throws `transient_not_committed` without an operation ID so a later `Commit` can settle the offset. Under `CommitPolicy::Auto`, `Mark` counts a checkpoint for the policy to store.
- `Seek` moves a partition to a `PollingStrategy`, or to a `Continuation` of that partition.
- C++ cannot cancel `Commit` and `Seek`, so each one ends at a deadline 10 s after its start, including any lock or hold wait. `Next` releases its handle lock while waiting, so `Seek`, `Partitions` and `Close` do not wait for `Next`'s timeout. The `Commit` and `Seek` of an `IggyConsumer` do the same.
- A failed read throws `ReadException`, which names its partition. After a message that does not decode, its `Skip()` holds the continuation past it.
- After a lost poll, `fetch_progress_uncertain` can report a skipped range in `Lost()`. It includes offsets that retention or a refusal prevented the reader from recovering and may include offsets another member processed. If `Revoked()` is also true, the lost poll committed the range before a rebalance moved the partition and no member delivers it automatically. Call `Next()` without abandoning or seeking to receive any retained batch and then any error that stopped the partition.
- Under every commit policy, two errors stop a partition until a `Seek`. The first is `history_unavailable` (87) for a position whose history is gone. The second is the sixth refusal in a row that a retry does not change, such as `unauthorized` (41), and `IsLastingRefusal()` is then true. While a lost read is still pending, such a stop throws `fetch_progress_uncertain` (14010) with an empty `Lost()` in place of its own error.
- If `Revoked()` is true, the unresolved read belongs to an assignment that ended. Call `Next()` again without abandoning or seeking. `FirstMissing()` gives the first potentially missing offset when known. For a stopped partition with `FirstMissing()`, after any needed `AbandonOperation`, call `Seek(partition, PollingStrategy::Offset(first_missing))` to read the range again or `Seek(partition, PollingStrategy::Next())` to skip it.
- Under `CommitPolicy::OnRead`, the reader also stops a partition that the client holds blocked.
  Its error is `partition_lane_blocked` (14009) for a block that another call on the client left,
  which can name either a committing read or an offset store or delete. Calling `AbandonOperation`
  immediately discards an unresolved offset write without proving its outcome. Over TCP, QUIC, and
  WebSocket, call `ResolveOperation` with the `OperationId()` first to prove an offset write and
  release the block (for a committing read it throws `fetch_progress_uncertain` without I/O). Over
  HTTP, a lost read of the reader itself fails with `fetch_progress_uncertain` (14010) and
  `ResolveOperation` reports `feature_unavailable`. Call `AbandonOperation` only for a committing
  read or when you accept dropping an unresolved write, and then call `Seek`. If a late binary
  reply or resolution released the block first, `AbandonOperation` throws `operation_not_retained`.
  Still call `Seek`.
- Under `CommitPolicy::OnRead`, a read from the stored offset whose reply does not decode also stops its partition until a `Seek`. Its error has no `Skip()`, because the reader does not know where that reply started.
- `Close` stops the reader, and a concurrent `Close` waits until the first one finishes before returning without re-throwing its error. Destroying a reader without `Close` moves no offset back and does not leave the group.

A consumer group reader joins its group in `Reader` and leaves it in `Close`. A group create or join with an unknown outcome throws its error, and the next `Reader` or `GroupConsumer` joins again. A join that landed keeps its member in the group until the session ends.

`IggyBlockingClient::StandaloneConsumer` and `GroupConsumer` build an `IggyConsumer`, which hands over one `ReceivedMessage` at a time through a reader, with the commit policy of the `PollOptions` of its `ConsumerOptions`. A standalone consumer reads the partitions of its options. A group consumer creates its group when it is missing, joins it, and leaves it in `Close`.
With `ConsumerOptions::SetCreateGroup(false)` it joins only a group that exists, and nothing is created. A group that the lookup before the join does not find fails with `consumer_group_name_not_found` (5003). A group that is deleted between that lookup and the join fails with `consumer_group_id_not_found` (5000). Over HTTP, which cannot join a group, a group consumer fails with `feature_unavailable` (5) whatever the option says.

`IggyConsumer::Next` returns `std::nullopt` when its timeout runs out, and under `CommitAfter::Processing` it counts the message handed over before. `IggyConsumer::Close()` stores as the commit policy says. Under `CommitPolicy::Auto` it throws `IggyException` if storing the final counted offsets fails or times out. The consumer still leaves its group.

`IggyBlockingClient::GeoGroupConsumer` builds an `IggyGeoConsumer`, which reads a [geo topic](../../core/server/docs/GEO_TOPICS.md#consumers) and its shadow topics as one consumer. Each topic has its own group of the same name, with its own offsets. A `GeoReceivedMessage` has the accessors of a `ReceivedMessage` and an `Origin()`, and a `GeoReadException` is a `ReadException` with the `Origin()` and the `Stream()` of its topic.

`IggyBlockingClient::StartPollMessages` runs the poll of `PollMessages` in the background and returns a `PendingPoll` at once. `Wait` returns its batch, or `std::nullopt` while the poll still runs.

`Cancel` aborts a non-committing poll immediately. For a `CommitPolicy::OnRead` poll on binary
transports, `Cancel` cancels an unsent poll before dispatch or sends a server-side cancel frame for
a parked poll, waiting up to two seconds for the server's one definitive reply. Over HTTP there is
no server-side cancel frame: once an `OnRead` request has been sent, the server may still wait up
to `max_wait` and advance the stored offset, and `Cancel` retains the in-flight HTTP task rather
than discarding a committed reply. In all cases, a batch or independent error from a poll that
already finished or whose committing reply was in flight stays available to one subsequent `Wait`
(or is delivered to a concurrent `Wait`). Destroying a `PendingPoll` aborts it without blocking and
discards any unread batch. A parked poll holds its connection, so start it on a client that sends
nothing else meanwhile.

The generated bridge offers the same reads as `Client::poll_messages` and `Client::reader`, with `default_poll_options()` and a `ReadErrorInfo` for the errors of `next`.

`StoreConsumerOffset` and `DeleteConsumerOffset` require an explicit partition on
TCP, QUIC, and WebSocket; an absent partition returns `invalid_identifier`.
An omitted partition, including the default on `DeleteConsumerOffset`, is for
HTTP only.

The binary session defaults to 256 active or retained mutations and 64 MiB of
frozen request bytes. Configure both limits with
`Builder().WithPendingOperations(max_operations, max_bytes)`. Both must be positive.
`FromConnectionString` accepts the same limits as `max_pending_operations` and
`max_pending_operation_bytes` query parameters for TCP, QUIC, and WebSocket.
HTTP continues to use its configured transport behavior and has no retained
operation recovery.

## List pages

`GetStreamsPage()`, `GetTopicsPage()`, `GetPartitionsPage()`, `GetConsumerGroupsPage()` and `GetUsersPage()` read one page of a list. A page holds `Items()` and `Next()`, the cursor text of the next page. `Next()` is absent on the last page.

A `PageQuery` sets the order, the direction, the limit and the cursor. The order is `PageOrder::Id` or `PageOrder::Created`, and the limit is 1 to 1000, 100 by default. A `NamedPageQuery` holds a `PageQuery` in `Page()` and adds a name filter. The streams, topics, consumer groups and users page methods take a `NamedPageQuery`. `GetPartitionsPage()` takes a `PageQuery`, which has no name.

```cpp
// Reads every stream whose name holds "orders", 50 streams per page.
void PrintOrderStreams(iggy::IggyBlockingClient &client) {
    iggy::NamedPageQuery query(iggy::PageQuery().SetLimit(50));
    query.SetName("orders");
    while (true) {
        const auto page = client.GetStreamsPage(query);
        for (const auto &stream : page.Items()) {
            Print(stream);
        }
        if (!page.Next()) {
            break;
        }
        query.Page().SetCursor(*page.Next());
    }
}
```

A cursor is valid only with the order, direction, name and parent of the query that returned it. If you pass `Next()` back, keep the other settings of the query. A page can be short or empty and still have a `Next()`. The name filter is case-sensitive text of 1 to 255 bytes.

An invalid query is refused with `invalid_command` (3) before anything is sent. Over TCP, QUIC and WebSocket, the server refuses a cursor of another order with `invalid_command` too. Over HTTP, a refusal of the server arrives as `http_response_error` (300).

Each transport reads pages through the Rust SDK, and the Rust integration tests cover all four transports. The E2E tests of this binding read pages over TCP only.

`GetStreams()`, `GetTopics()`, `GetConsumerGroups()` and `GetUsers()` return the whole list. Over TCP, QUIC and WebSocket, they read pages of 1000 in id order, so the result is not one consistent read. If the server answers a page with the cursor it was sent, they throw, because such a walk never ends. Over HTTP, the server builds the list from its pages and sends one reply.

`GetStream()`, `GetTopic()` and `GetConsumerGroup()` return `std::nullopt` for a resource that does not exist, as the Rust SDK returns `None`. `GetTopic()` also returns `std::nullopt` when the stream does not exist, but `GetConsumerGroup()` throws when the stream or the topic does not exist. Over HTTP, it returns `std::nullopt` in these cases too, because the server answers a missing stream, topic or group with the same status, 404.

`GetUser()` returns `std::nullopt` for a user that does not exist, and `GetClient()` for an id that no connection has. `GetConsumerOffset()` returns `std::nullopt` for a consumer or a consumer group without a stored offset in the partition, also for a group that does not exist. For a stream, topic or partition that does not exist, it throws over TCP, QUIC and WebSocket. Over HTTP, it returns `std::nullopt` for those too, because the server answers them with 404 as well.

The generated bridge returns an empty vector in place of `std::nullopt`, because cxx has no `Option`.

Over TCP, QUIC and WebSocket, the `GetTopic()` reply of a topic with very many partitions can be too large. The server then sends the error `reply_too_large` (97) in place of the reply. `GetTopic()` throws it with that code. `GetPartitionsPage()` reads those partitions in smaller replies.

## Metadata changes

`GetMetadataChanges()` reads the node's change log: one record per public result of a committed metadata operation, such as a stream created, a topic renamed, a user's permissions changed or a session closed. A mirror keeps a cursor, asks for the records after it, and stores the returned `Next()` cursor. The call needs root or the global `manage_servers` permission and works on every transport.

```cpp
// Pages the current state into a private staged copy, then returns the query that follows the changes after it.
iggy::MetadataChangesQuery Rebuild(iggy::IggyBlockingClient &client, const std::vector<iggy::MetadataChangeGroup> &groups) {
    ClearStaged();
    auto query = iggy::MetadataChangesQuery::Current().SetGroups(groups);
    while (true) {
        const auto page = client.GetMetadataChanges(query);
        switch (page.Status()) {
            case iggy::MetadataChangeStatus::Ok:
                break;
            case iggy::MetadataChangeStatus::Behind:
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                continue;
            case iggy::MetadataChangeStatus::Expired:
            case iggy::MetadataChangeStatus::Reset:
                ClearStaged();
                query = iggy::MetadataChangesQuery::Current().SetGroups(groups);
                continue;
        }
        for (const auto &item : page.Items()) {
            StageItem(item);
        }
        if (!page.CurrentPageToken()) {
            return iggy::MetadataChangesQuery::After(*page.Next()).SetGroups(groups);
        }
        query = iggy::MetadataChangesQuery::Current(*page.CurrentPageToken()).SetGroups(groups);
    }
}

void Follow(iggy::IggyBlockingClient &client, const std::vector<iggy::MetadataChangeGroup> &groups) {
    auto query = Rebuild(client, groups);
    while (true) {
        const auto page = client.GetMetadataChanges(query);
        switch (page.Status()) {
            case iggy::MetadataChangeStatus::Ok:
                for (const auto &record : page.Records()) {
                    if (const auto *stream = std::get_if<iggy::MetadataStreamChange>(&record.Change())) {
                        ApplyStream(*record.Kind(), *stream);
                    }
                }
                query = iggy::MetadataChangesQuery::After(*page.Next()).SetGroups(groups);
                if (!page.HasMore()) {
                    std::this_thread::sleep_for(std::chrono::seconds(1));
                }
                break;
            case iggy::MetadataChangeStatus::Behind:
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                break;
            case iggy::MetadataChangeStatus::Expired:
            case iggy::MetadataChangeStatus::Reset:
                query = Rebuild(client, groups);
                break;
        }
    }
}
```

`Expired` means the log no longer holds the history after the cursor, and `Reset` means the cursor belongs to another history, for example after the data directory was rebuilt. Either way the mirror rebuilds from current state pages, as it does on start, and then follows the changes after the anchor they return. Each scan begins from an empty staged state, so nothing an abandoned scan staged survives. Persist a cursor with `MetadataChangeCursor::ToString()` and restore it with `MetadataChangeCursor::Parse()`.

Current pages need the parent groups of every selected group, for example `topics` with `streams`. Keep a rebuilt state private until a change page answers `Ok` with `HasMore()` false and a `HeadOp()` at or above the last current page's. An invalid query is refused with `invalid_command` before anything is sent.

A record or item this build does not know arrives as `MetadataUnknownChange` or `MetadataUnknownItem` with its codes and raw body on TCP, QUIC and WebSocket, and as `MetadataUnknownJsonChange` or `MetadataUnknownJsonItem` with its names and whole JSON object on HTTP. Records carry option values as the read routes return them, never key material.
