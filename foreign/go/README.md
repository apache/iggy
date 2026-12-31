<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-darkbg.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg">
    <img alt="Apache Iggy" src="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg" width="320">
  </picture>
</div>

# Go SDK for Apache Iggy

Official Go client SDK for [Apache Iggy](https://iggy.apache.org) message streaming.

The client speaks the VSR wire protocol over TCP, with or without TLS.
Concurrent requests share one managed connection per replica and one logical
session. VSR is the only protocol it supports.

## Installation

The current source requires Go 1.25 or newer. From your application module,
install a release compatible with your server:

```bash
go get github.com/apache/iggy/foreign/go
```

Unversioned `go get` selects the latest stable release. VSR support starts
with `v0.9.0`. For unreleased changes,
build both SDK and server from the same checkout; `examples/go/go.mod`
replaces this module with the local SDK source.

## Running a server

From the repository root, build and start a VSR server using a new,
disposable data directory. The root environment variables bootstrap a new
instance; they do not replace credentials recovered from disk or peers:

```bash
cargo build --bin iggy-server

IGGY_PATH=/tmp/iggy-go \
IGGY_TCP_ADDRESS=127.0.0.1:8090 \
IGGY_HTTP_ENABLED=false IGGY_QUIC_ENABLED=false IGGY_WEBSOCKET_ENABLED=false \
IGGY_ROOT_USERNAME=iggy IGGY_ROOT_PASSWORD=iggy \
IGGY_ENCRYPTION_ENABLED=true IGGY_ENCRYPTION_KEY="$(head -c 32 /dev/urandom | base64)" \
target/debug/iggy-server
```

QUIC, WebSocket and HTTP are enabled by default on ports 8080, 8092 and 3000.
Disable the ones you do not need so they cannot race with another process.
The encryption variables enable at-rest encryption with a server key. Leave
them out for a plaintext server. The stream option end-to-end tests need them.

## Resource options

Streams, topics and users carry options from one server catalog. `CreateStream`, `CreateTopic` and `CreateUser` take typed option structs, and `UpdateStream`, `UpdateTopic` and `UpdateUser` take sparse patches: a nil field keeps its stored value, `Reset` returns a key to its default. `DescribeOptions` lists the catalog the server serves. `Raw`, `Options` and `RawReset` carry keys newer than this build, and the server decides whether such a patch is valid.

```go
key := make([]byte, iggcon.StreamEncryptionKeyLength)
if _, err := rand.Read(key); err != nil {
    log.Fatal(err)
}
stream, err := cli.CreateStream(ctx, "orders", &iggcon.StreamOptions{EncryptionKey: key})
if err != nil {
    log.Fatal(err)
}
source, _ := stream.EncryptionKeySource()
fingerprint, _ := stream.EncryptionKeyFingerprint()
log.Printf("key source %s, fingerprint %s", source, fingerprint)

streamId, _ := iggcon.NewIdentifier(stream.Id)
partitions := uint32(3)
expiry := iggcon.Duration(time.Hour.Microseconds())
durability := iggcon.DurabilityPersisted
topic, err := cli.CreateTopic(ctx, streamId, "events", &iggcon.TopicOptions{
    PartitionsCount: &partitions,
    MessageExpiry:   &expiry,
    Durability:      &durability,
})
if err != nil {
    log.Fatal(err)
}

topicId, _ := iggcon.NewIdentifier(topic.Id)
size := uint64(10 << 30)
if err := cli.UpdateTopic(ctx, streamId, topicId, iggcon.TopicUpdate{
    MaxTopicSize: &size,
    Reset:        []iggcon.TopicOptionKey{iggcon.TopicOptionMessageExpiry},
}); err != nil {
    log.Fatal(err)
}
```

The sample is `Example_resourceOptions` in `client/example_resource_options_test.go`.

A geo topic takes six durations of its own, in microseconds: `FreshUploadInterval`, `ConsumerOffsetUploadInterval`, `PositionsPublishInterval`, `TombstoneGrace`, `PositionsResumeTimeout` and `LongTermRewriteMaxInterval`. Each overrides the server setting of the same name, and nil leaves that setting. Zero is a value and is sent. `TopicUpdate` can set them, but not reset them. A normal topic refuses them.

Any topic takes two byte sizes for its reads from the object store. `ReadCacheSize` is the memory each node keeps for what the topic's reads fetch, divided between its partitions, and zero keeps nothing. `ReadAhead` is the most bytes that readahead fetches in front of a sequential reader, and zero turns readahead off.
Nil leaves each node's `[tiered_storage]` setting of the same name, and `Topic` reports nil there too. `TopicUpdate` can change them on any topic, geo included, but not reset them. They and the six durations are the only keys an update may change on a geo topic.

A stream encryption key is exactly 32 random bytes. Never derive it from a password: the fingerprint reads would then be an offline guessing oracle. The key travels inside the create request over the client's transport, so use TLS when the network between client and server is not trusted.

The server stores the key wrapped under its own key and never returns it. Reads report only its source and fingerprints. Without a key, a server with encryption enabled generates one for the stream, and a server without it keeps the stream plaintext and refuses a client key.

## List pages

`GetStreams`, `GetTopics`, `GetConsumerGroups` and `GetUsers` return a whole list. Each of them reads the list in pages of at most 1,000 items, so the result is not one consistent read. Every page keeps the sign-in and the deadline that the call started with. An entity that someone creates or deletes during the walk can appear or not appear. If the `Next` of a page is the cursor that its request sent, the call fails with `ierror.ErrInvalidFormat`.

`GetStreamsPage`, `GetTopicsPage`, `GetPartitionsPage`, `GetConsumerGroupsPage` and `GetUsersPage` return one page. To read the next page, send the same query with the `Next` of the page as its `Cursor`. A page can be empty and still have a `Next`.

```go
func printStreams(ctx context.Context, cli iggcon.Client) error {
    query := iggcon.NamedPageQuery{PageQuery: iggcon.NewPageQuery()}
    for {
        page, err := cli.GetStreamsPage(ctx, query)
        if err != nil {
            return err
        }
        for _, stream := range page.Items {
            log.Printf("%d %s", stream.Id, stream.Name)
        }
        if page.Next == nil {
            return nil
        }
        query.Cursor = page.Next
    }
}
```

`Order` selects `PageOrderID` or `PageOrderCreated`, and `Descending` reverses it. The page methods of streams, topics, consumer groups and users take a `NamedPageQuery`: a `PageQuery` with a `Name`. `Name` keeps the entries whose name holds the text, case-sensitive. `GetPartitionsPage` takes a `PageQuery`, which has no name.

The client refuses a query that breaks the page rules with `ierror.ErrInvalidCommand`, before it sends anything. Examples are a limit outside 1 to 1000 and a name that is empty or longer than 255 bytes. A cursor prints and parses as the `pg1_` text form that the HTTP API and the CLI use. The client does not read the bytes of a cursor. The server refuses a cursor that it cannot use, also with `ierror.ErrInvalidCommand`.

## Metadata changes

`GetMetadataChanges` reads the node's change log: one record per public result of a committed metadata operation, such as a stream created, a topic renamed, a user's permissions changed or a session closed. A mirror keeps a cursor, asks for the records after it, and stores the returned `Next` cursor. The call needs root or the global `manage_servers` permission.

```go
func followMetadataChanges(ctx context.Context, cli iggcon.Client, groups ...iggcon.MetadataChangeGroup) error {
    query := iggcon.NewMetadataChangesQuery(iggcon.EarliestMetadataChangeStart(), groups...)
    for {
        page, err := cli.GetMetadataChanges(ctx, query)
        if err != nil {
            return err
        }
        switch page.Status {
        case iggcon.MetadataChangeStatusOk:
            for _, record := range page.Records {
                log.Printf("op %d %s: %+v", record.Op, record.Kind, record.Body)
            }
            if page.Next != nil {
                query.Start = iggcon.AfterMetadataChangeStart(*page.Next)
            }
            if !page.HasMore {
                time.Sleep(time.Second)
            }
        case iggcon.MetadataChangeStatusBehind:
            time.Sleep(100 * time.Millisecond)
        default:
            if query.Start, err = rebuildMetadataMirror(ctx, cli, groups); err != nil {
                return err
            }
        }
    }
}

// rebuildMetadataMirror pages the current state, then returns the position to
// follow from.
func rebuildMetadataMirror(
    ctx context.Context,
    cli iggcon.Client,
    groups []iggcon.MetadataChangeGroup,
) (iggcon.MetadataChangeStart, error) {
    query := iggcon.NewMetadataChangesQuery(iggcon.CurrentMetadataChangeStart(nil), groups...)
    for {
        page, err := cli.GetMetadataChanges(ctx, query)
        if err != nil {
            return iggcon.MetadataChangeStart{}, err
        }
        switch page.Status {
        case iggcon.MetadataChangeStatusBehind:
            time.Sleep(100 * time.Millisecond)
            continue
        case iggcon.MetadataChangeStatusExpired, iggcon.MetadataChangeStatusReset:
            query.Start = iggcon.CurrentMetadataChangeStart(nil)
            continue
        }
        for _, item := range page.Items {
            log.Printf("%s: %+v", item.Group, item.Body)
        }
        switch {
        case page.CurrentPageToken != nil:
            query.Start = iggcon.CurrentMetadataChangeStart(page.CurrentPageToken)
        case page.Next != nil:
            return iggcon.AfterMetadataChangeStart(*page.Next), nil
        default:
            query.Start = iggcon.CurrentMetadataChangeStart(nil)
        }
    }
}
```

The sample is in `client/example_metadata_changes_test.go`.

`MetadataChangeStatusExpired` means the log no longer holds the history after the cursor, and `MetadataChangeStatusReset` means the cursor belongs to another history, for example after the data directory was rebuilt. Either way the mirror rebuilds from current state pages and then follows the changes after the anchor they return.

Current pages need the parent groups of every selected group, for example `MetadataChangeGroupTopics` with `MetadataChangeGroupStreams`. Keep a rebuilt state private until a change page answers `MetadataChangeStatusOk` with `HasMore` false and a `HeadOp` at or above the last current page's.

Record and item bodies are typed by kind and group, for example `*iggcon.MetadataStreamChange` or `*iggcon.MetadataUserPermissionsUpdated`. A group or kind newer than this build arrives as `*iggcon.MetadataUnknownBody` with its raw codes on the record, so a mirror that cannot apply it can stop without advancing its cursor.

A query that breaks the request rules, such as a limit outside 1 to 1000 or a time bound with a latest or current start, is refused with `ierror.ErrInvalidCommand` before anything is sent. Cursors and page tokens print and parse as the `mc1_` and `cs1_` text forms the HTTP API and the CLI use. Page tokens also implement `encoding.TextMarshaler` and `encoding.TextUnmarshaler`, so `encoding/json` stores them as their `cs1_` text.

## Delivery semantics

Receipt access follows the server's [session and revocation policy](../../core/server/README.md#sessions-and-retry-receipts).
An unresolved operation cannot recover its receipt after its original session
ends, even after a new login or account reactivation. A fresh send can duplicate
that operation.

Each node counts the messages in its stream, topic and system stats. After a
successful send, a node that is not the partition primary shows the new count
only after the next prepare or commit broadcast. When no other write follows,
this delay is at most `cluster.commit_busy_heartbeat_interval` (500 ms by default).
See [metadata freshness and counters](../../core/server/README.md#metadata-freshness-and-counters).

`SendMessages` returns any placements the server reports. Replicated mutations
replay the same frozen request, client identity, and request ID after an uncertain
reply. Once uncertain, only a matching final committed-result proof can settle
the operation. A reconnect binds the existing session, also after a stale client
eviction; a terminal session refusal ends its retained operations and permits a
new registration. While the client registers that new session by itself, a call
that it did not send waits for the session. So does a call that starts while
`Connect` signs in. Then the call goes out under the new session. If no session
comes before the call deadline, the call fails with 58, and the caller can retry
it.

If the server refuses the current credentials of that registration, with code 4, 40, 42, 43, 44, 47, 53 or 54, every call that waits for it fails with 40 and the refusal as its cause. Such a refusal blocks automatic sign-in until another explicit sign-in. `Connect`, including after `Disconnect`, cannot unblock it. If a committed password change already updated the same owner's credentials, refusal of the older password retries the updated credentials.

Other refusals keep the last sign-in and leave the session owed. After a session loss the client keeps registering, and a call that waits for the session fails with 58 at its deadline. A call that waits for a `Connect` fails with 58 and the refusal as its cause, and a later `Connect` can retry the sign-in. A `Connect` whose own sign-in is refused returns the refusal itself. The client also logs every refusal.

A sign-in, a logout or a disconnect by the application ends every call that
started before it. A call that did not change server state fails with 40. A
mutation that possibly changed server state ends uncertain. A fetch with
auto-commit whose reply arrived returns its sections, because the server stored
their offsets. No call goes out under a session that the application opened
after the call started.

A reply with status 30 (`StaleClient`) can deny one attempt, because the server
no longer attaches the link to the session. Usually the session ended, for
example because an administrator deleted or deactivated the user. But after a
state transfer, which copies the state of another replica, a replica also denies
a live session with 30. So the client closes only that link, as after a stale
client eviction, and the next link binds the session again. If the bind
succeeds, the session keeps its retained operations and its consumer group
membership. If the server refuses the bind, the client registers a new session,
as after any terminal session refusal.

A committed 30 means that the replicated metadata ended the session, so the
client drops the session at once. A committed 30 still settles an uncertain
operation, like any other committed rejection.

The client registers a new session with the credentials of the last explicit sign-in. After a successful session, `Disconnect` makes the client forget that sign-in. If automatic sign-in is allowed and the client has no remembered sign-in, it uses the `WithAutoLogin` credentials.

After `LogoutUser`, only an explicit sign-in or a `Connect` after `Disconnect`
registers a new session. `LogoutUser` signs out locally on success, on a
committed server outcome, on an uncertain outcome (`OperationUncertain`), or
when stopping an automatic recovery on an already-unbound session (returning
`nil`). Pre-admission and uncommitted refusals (`ErrTransientNotAccepted`,
`ErrLifecycleBusy`, `ErrFreeSpaceReserveReached`, `ErrNotConnected`,
`ErrClientShutdown`, `ErrPendingOperationsFull`, `ErrPendingOperationTooLarge`,
`LaneBlocked`, `context.Canceled`, `context.DeadlineExceeded`) keep the sign-in
and any automatic recovery. When `LoginUser` or `LoginWithPersonalAccessToken`
replaces a bound session, it tries to log out the old session across ready links
within a bounded timeout; if no node answers within that cap, the old session
can linger until its lease expires.

When a password change or a rename of the signed-in user commits, the client updates its credentials. This applies to typed calls, `SendBinaryRequest` and `ResolveOperation`. A rejected change leaves the credentials unchanged.

`SendBinaryRequestToReplica(ctx, code, payload, replicaID)` sends a raw command to one node of a cluster, named by the replica id that cluster metadata returns.

Each node answers non-replicated commands such as `GetStats` from its own state, so this reads the state of that node. Replicated commands, polls, fetches, deferred-request cancellations, consumer-offset reads and session-control codes fail with `ErrInvalidCommand` before anything is sent. An id that cluster metadata does not name fails with `ErrInvalidIdentifier`. An unreachable node is retried until the request deadline, and `ErrNotPrimary` is returned rather than sent to another node.

If a mutation remains uncertain when its call ends, `errors.As` exposes
`errors.OperationUncertain` with an exact `uint64` `OperationID`. The SDK retains
that request and blocks later mutations on its lane with `errors.LaneBlocked`
carrying the same ID. Other partitions and pure reads can continue. Metadata
mutations share one lane; partition mutations use the partition incarnation
and partition ID.

Call `ResolveOperation(ctx, operationID)` to resume that exact request. A proven
business rejection returns its original error and releases the lane. The client
keeps the last `maxOperations` outcomes that its replays proved, also across a
session reset. So a later `ResolveOperation` of the same ID returns that outcome
without a request, also after another caller resolved the operation first.

Adding these two methods to `contracts.Client` requires external implementations,
wrappers, and mocks to implement them. The exported
`IggyTcpClient.HandleLeaderRedirection` method has been removed; replica routing
and reconnection are managed by the client.

If the application accepts the uncertainty, call
`AbandonOperation(ctx, operationID)` to release local recovery ownership.
Abandoning does not cancel server execution or make a new application send safe
from duplication. A `ResolveOperation` that is still running keeps the lane
until it ends, so later mutations still queue behind its replay. The client also
keeps the outcome that this replay proves. `errors.OperationNotRetained` does not
establish the outcome. Either the client never proved it, because a session
reset or an abandon came first, or the proven outcome aged out. An unknown ID
gets the same error.

`tcp.WithPendingOperations(maxOperations, maxBytes)` configures the shared bound
for active and retained mutation frames. Both values must be positive. Defaults
are 256 operations and 64 MiB, including each 256-byte header. Admission waits
within the call deadline before allocating a request ID; an oversized frame
fails locally. Writer references keep their bytes charged after abandonment or
session reset until the writer releases them. Calls without an earlier context
deadline have a 30-second operation budget.

Managed connections reconnect independently, with at most four simultaneous
dials and bounded exponential jitter. Each replica connection dials the address
that its node advertises in the cluster roster. With a one-node roster, it dials
the `tcp.WithServerAddress` endpoint instead, so a single node behind a port
mapping or a port-forward stays reachable. `tcp.WithHeartbeatInterval` controls
activity on every ready replica connection; the default is five seconds and a
nonpositive interval disables it. Logout, disconnect, and close stop the tasks.

After a session loss, the client registers a new session by itself. A
registration that loses its link or reaches no endpoint goes again after the
reconnect backoff. A terminal refusal, a disconnect or a close stops it.
A sign-in by the application also stops it and uses the supplied credentials.
Any failed explicit attempt, including invalid input, cancellation, timeout or
roster discovery failure after Register succeeds, discards its tentative session
and requires another explicit sign-in. The sign-in does not wait for a pending
automatic registration, and late completion cannot replace a newer session.

With server 0.10.1-edge.2, a password change keeps the binary session that submitted it and ends the account's other sessions. Deleting or expiring a personal access token ends access for the sessions opened with it. A valid personal access token can open a new session after a password change. Logout, lease expiry and account deactivation also end session access.

Crash durability follows the topic's `durability` policy: `replicated`
confirms replication, while `persisted` also waits for the required replicas
to persist the message data. An empty confirmation list is a valid success
but does not by itself prove that new messages were appended.

This SDK uses binary client protocol 0.12.5. The client uses `GetPartitionEpochRoute` (command 110) when it negotiates epoch routing. With protocol 0.12.3, it uses `GetPartitionRoute` (command 105) for static routes.

In a cluster, sends, polls, and consumer offset operations use the authoritative partition route. Metadata and membership operations use the metadata primary. Every replica link binds the same session, so partition routing preserves consumer-group membership. Route aliases share view and refusal fences. Route and topic caches have bounded capacity.

Use SDKs and servers from the same protocol generation and fresh storage for
this wire-contract cutover. The server refuses the previous storage format;
there is no implicit migration or fallback to retired routing commands.

`Next` polls and polls with `iggcon.OnReadCommit()` can advance progress before replying. A 57 reply, a lost reply or an eviction after sending ends a `Next` poll that stores nothing with 57, and a poll that stores its offset with `errors.FetchProgressUncertain` (14010) naming the operation, because the server can have stored it.

An error reply of a poll or fetch that stores its offset is uncertain too, unless its status proves that nothing was stored (the `commit_outcomes` table of the shared deferred polling vectors).

A `Next` poll that stores nothing releases its lane barrier and creates no retained operation. A poll or fetch that stores its offset and ends uncertain keeps the progress of its partitions blocked: the next poll or fetch of the partition that stores its offset and every offset store or delete of it fail with `errors.PartitionLaneBlocked` (14009) naming the operation, also after a reconnect and a new session of the same client, until `AbandonOperation(operation)`.

A later poll from `Next` starts after what the server stored. Pure reads retry within their deadline. Known non-admission replies 58
and 89 can retry without changing the frozen request. Manual offset writes are
replicated mutations and use the exact-ID recovery API above.

Each partition also has a progress lane, which admits one call at a time in
arrival order. Progress polls and consumer offset reads, stores and deletes
take it. Sends take only the mutation lane of the partition, so a parked
progress poll does not delay a send of the same client. An offset store or
delete takes both lanes. If it stays uncertain, it blocks the later progress
polls and offset calls of its partition with `errors.LaneBlocked` until you
resolve or abandon it. An uncertain send blocks only later mutations.

## Reading messages

The SDK reads messages at three levels: `PollMessages` reads one partition, a `reader.PartitionReader` reads many partitions in batches, and a `reader.IggyConsumer` hands over one message at a time. All three take `iggcon.PollOptions`, whose `CommitPolicy` says who stores the consumer offsets.

### Poll one partition

`PollMessages` lets the server hold the request until messages arrive. It waits up to `MaxWait` for `MinCount` messages and returns at most `Count` messages and `MaxBytes` of records. The call ends after `MaxWait` plus 10 s, or at the deadline of its context.

```go
options := iggcon.WaitPollOptions(5 * time.Second) // 1000 messages, 1 MiB, nothing stored
options.Commit = iggcon.OnReadCommit()
polled, err := client.PollMessages(ctx, stream, topic, 0, iggcon.DefaultConsumer(),
    iggcon.NextPollingStrategy(), options)
```

`iggcon.ManualCommit()` (the default) stores nothing, and the application stores a checkpoint with `StoreConsumerPosition`. `iggcon.OnReadCommit()` makes the server store the offset of the last message it returns as part of the read, in one round trip. While the primary stays up a message is delivered at most once. A failover before the store replicates can deliver the last batch again.

A poll of one partition refuses `iggcon.AutoCommitPolicy(...)` with `errors.ErrInvalidConfiguration`, because it has nothing to count. A reader and a consumer accept it.

A first message larger than `MaxBytes` comes alone in the reply, up to `iggcon.MaxRecordSize`. A `Last` poll of more than one message whose first message is larger than `MaxBytes` fails with `errors.ErrInvalidSizeBytes`. `PolledMessage.Checkpoint` and `CheckpointAt` name the position after a message with the history of its partition.

`PolledMessage.Continuation` is the strategy after the last message, bound to its partition, and a poll or a seek of another partition refuses it with `errors.ErrInvalidCommand`.

When the context of a poll with `OnReadCommit` is cancelled, the SDK cancels the poll on the server and waits for its one reply: refused with `errors.ErrTransientNotAccepted` (58) when the cancel won and nothing was stored, or with what the server read and stored, which the call returns. Until then the offset calls of the partition wait, so they never race a late store.

If the connection loses the reply, the call returns `errors.FetchProgressUncertain` (14010) and blocks progress on that partition until `AbandonOperation`. After the abandon, the next `Next` poll starts after the last offset the lost read stored.

The client holds up to 64 deferred polls at once. A call waits for a free slot within its deadline. When `Close` starts, a committing poll or fetch that has yet to enter the write queue returns `errors.ErrClientShutdown`. For a queued request, `Close` waits for the result and reports any unresolved offset.

### Partition reader

`reader.NewPartitionReader` reads the partitions of a topic in batches.

It groups the partitions by their primary and reads the partitions of a group together.

It puts the partitions that a read served last at the end of the next one so a busy partition does not starve the others, and spreads the partitions that hold more messages than their last read returned over the free prefetch slots, one read each with the whole `Count` and `MaxBytes`, while the quiet partitions of a group share one read that waits on the server.

Under `OnReadCommit` every read stores, so a group holds one read that waits at a time, and a waiting `Next` fills the free slots with the backlogged partitions, one committing read per partition.
The reader asks for the first unread message of a partition with no wait on the server.
Without one, it asks again after each retry interval, so that message can arrive up to one retry interval late.

It regroups after a primary moves, keeps a prefetch, and stays usable after an error. If a lookup of the groups fails, the partitions read on with the last good groups, and the lookup runs again after the retry interval. A partition that its primary refused waits for the end of the next lookup.

A standalone consumer names its partitions with `reader.WithPartitions`. A consumer group reader joins its group, follows its assignment and leaves the group in `Close`.

For consumer groups, `reader.NewPartitionReader` and `reader.NewIggyConsumer` require a comparable client after `Unwrap()`. If your custom client contains a map, slice or func field (or an interface field holding one), pass a pointer to it. Passing a non-comparable value returns `ierror.ErrInvalidCommand`.

In the Go SDK, one client can open only one reader or consumer for the same stream, topic and group (this guard is Go-only). A second open returns `ierror.ErrInvalidCommand`. A failed join or a completed close releases the reservation. Use the same identifiers each time. The client treats a name and a numeric ID as distinct, even if they identify the same resource.

The server refuses a missing group with `ierror.ErrConsumerGroupIdNotFound` (5000). The reader reports `ierror.ErrConsumerGroupNameNotFound` (5003) and wraps the server error. If the group disappears later, `Next` returns the same error in a `reader.ReadError`.

An unknown join or leave outcome blocks metadata writes on the client. The reader abandons an uncertain join immediately and abandons an uncertain leave during `Close`. If the first join has an unknown outcome, `reader.NewPartitionReader` returns the error. If that join succeeded on the server, the client remains a member until its session ends.

After a lost session, the reader joins again. If the result is unknown, the next sync checks membership and the reader retries the join if necessary. Later calls to `Close` wait for the first call and return its result unless their own context ends first.

A fetch reads only from an offset or `Next`. So a partition at a timestamp or `Last` position first polls without a store. It reads on from the offset of the first message of the reply. A timestamp poll asks for one message. A `Last` poll asks for the `Count` of the reader, so a `Last` start delivers the last `Count` messages under every commit policy. Without such a message, the partition polls again.

```go
partitionReader, err := reader.NewPartitionReader(ctx, client, stream, topic, iggcon.DefaultConsumer(),
    reader.WithPartitions(0, 1, 2), reader.WithStart(iggcon.FirstPollingStrategy()))
batch, err := partitionReader.Next(ctx)
checkpoint, _ := batch.Checkpoint()
err = partitionReader.Commit(ctx, checkpoint)
err = partitionReader.Close(ctx)
```

`Next` returns the next batch of one partition, never empty, in offset order within one generation of the partition: from its first read, from each `Seek`, and from each new assignment. A cancelled `Next` leaves its batch in the reader. The default wait of a reader is 5 s (`reader.DefaultMaxWait`).

- `ManualCommit`: `Commit` stores the offset of a delivered checkpoint, forward only within a generation. The reader abandons a store with an unknown outcome, and `Commit` returns its error. So a retry of `Commit` can store.
- `OnReadCommit`: the server stores each read, and the reader reads only for a waiting `Next`. After a read whose reply was lost, the reader abandons it, waits its retry interval, and its next read starts after what the lost read stored. The reader reads those messages again without a store and delivers them first.
  If the partition no longer holds some of them, for example after retention, `Next` returns a `reader.ReadError` in their place. It wraps `errors.FetchProgressUncertain` and names their range in its text and in `Lost`, a `reader.OffsetRange`. A forward jump without such a lost read is a store of the application or of another session, and the reader goes on from there.

  If a partition stops while the reader reads those messages again, `Next` first returns such a `reader.ReadError` for the rest of them. It then returns the batch that the reader read after them, and then the error that stopped the partition. `errors.ErrHistoryUnavailable` for that read stops the partition too, because the read names the history of those messages. The error for a lost range does not stop its partition, so it needs no `Seek`.

  The start of `reader.WithStart` applies only to a partition without a stored offset. A partition with one resumes after it. A seek moves the stored offset.

  A partition that leaves the assignment still hands over the reads that the server stored for it. If a lost read of that partition stored a known range that the reader did not read again, `Next` first returns a `reader.ReadError` that wraps `errors.FetchProgressUncertain` and names that range the same way. `Close` does not move the offset of a partition that left, so its batches that `Next` did not return before `Close` are lost for the group.

  From its start until it moves or fails, a `Seek` holds back the reads of its partition.
  It first waits for the committing read in flight of the partition and for the write of an earlier seek of the partition.
  That read can wait on the server up to the max wait. The seek does not wait for the seeks of other partitions.
  Then a seek to an offset above 0 stores the offset before it.
  If the partition has a stored offset, a seek to offset 0 or `First` deletes it instead,
  so the reads replay the partition.
  A seek to a timestamp first finds the first message at it with a read that stores nothing.
  Then it seeks to the offset of that message. Without such a message it stores nothing.
  Other seek strategies store nothing. A seek to `Last` reads by offset until it finishes the last `Count` messages, even across several replies. It then resumes at `Next`.

  The seek moves only after its writes succeed. A store or delete refused as not the owner first goes once more, as described for `errors.ErrConsumerGroupPartitionNotOwned` below. A refused store, lookup, delete or read fails the seek and leaves the partition as it was. If the partition leaves the assignment after the `OnRead` write already landed, `Seek` returns `errors.ErrConsumerGroupPartitionNotOwned` and the stored offset may have moved.

  After a write with an unknown outcome, the reader abandons it and reads again what a jump of the stored offset skips.
  `Close` then restores the close point from before the write:
  the last delivered message, or the offset before the first message that the reader read and did not deliver.
  Without such a point, the seek looks up the stored offset before its write,
  and `Close` stores that offset again, or deletes the offset if none was stored.
  A batch that arrives after the write decides instead.
  A partition whose position follows the stored offset, such as a `Next` start before its first read, names no offset.
  The seek looks up the stored offset for it too,
  and after a write with an unknown outcome the partition reads on after that stored offset.

  After such a delete, a restart applies the start again. A seek whose context ends before its write changes nothing. A seek whose context ends after it sent its write returns at once and finishes in the background. A later seek of the partition waits for it, and the logger reports a failure of that write.

  `Close` waits for a seek in progress. Then it moves the offset of each partition with undelivered batches back to its last delivered message. A partition that delivered none moves before the first of those batches. A partition whose reads returned no batch moves back only over what they stored. A write of `Close` with an unknown outcome fails it. The reader abandons that write, so it does not block a later write of the partition on the same client. `Commit` and `Mark` are refused.

  The server stores the offset of each read before `Next` returns its batch. A crash, or a reader that stops without `Close`, loses the batches that the reader held: up to the effective budget of `reader.WithPrefetchMessages`, which holds at least 32 batches. `ManualCommit` and `AutoCommitPolicy` store offsets after delivery instead.
- `AutoCommitPolicy(auto)`: the reader counts each batch as `auto.After` says
  (`CommitAfterProcessing` at the next `Next` or `Close`, `CommitAfterDelivery` when `Next` returns it,
  `CommitAfterMarked` on `Mark`), and stores the latest counted position at `auto.Interval`, on `auto.Every`,
  before a rebalance takes a partition away, and in `Close`.
  The reader abandons a store with an unknown outcome. So that store does not block the next store of the partition.
  `iggcon.DefaultAutoCommit()` stores every 10,000 messages or 5 s after processing.

A `*reader.ReadError` names its partition. `errors.ErrHistoryUnavailable` stops a partition until `Seek` when its position came from an earlier read of a history that is gone. A section that does not decode is read again one message at a time: every good message is delivered, and a message that does not decode stops its partition with `Skip`, the continuation after it.

`errors.ErrTieredReadFailed` stops a partition until `Seek` at the first refusal: the object store refused the read of tiered data for good, so the reader does not send it again.

`errors.ErrConsumerGroupPartitionNotOwned` on a read is no leave,
because a new session and a move of the partition away and back look the same.
The partition keeps its position and what `Close` needs of it.
The reader asks for a new assignment and reads the partition again after a wait.
The wait is the retry interval after the first refusal and doubles with each refusal in a row, up to 32 times the retry interval.
Until a read names the new owner, the reads and writes of the partition name owner generation 0.
The sixth refusal in a row reports one error, and the count starts again. Only a leave that a new assignment shows drops the state of the partition.
A refusal that a retry does not change is retried with a doubling wait and stops its partition after six in a row.

The reader reports `errors.ErrUnauthenticated` once for the whole reader, including during partition discovery. It keeps retrying and resumes when the client signs in again.

If a partition stays assigned across an ownership change, `Commit` and automatic stores read the committed group offset before writing a checkpoint from the previous owner. They skip the write if the group has already reached or passed that checkpoint. This check is best effort because a previous owner's store that is still replicating is not yet visible. If the lookup fails, the reader leaves the offset unchanged and `Commit` returns the lookup error.

A store or delete refused as not the owner, of a partition that the reader still reads, is no leave either.
The reader reads the partition once without a store, for the owner that the server installed,
and sends the write once more under that owner.
It retries a transient refusal of that read until the caller of the write cancels.
The refusal of a primary that moved is transient too.
The start of `Close` ends the retry of a `Commit` too. That `Commit` returns its first error and stores nothing more.
For a seek whose context ended, and for an `AutoCommitPolicy` store in the background, the caller is the reader.
So when `Close` starts, their retry ends, and the logger reports the error.
If that read is refused otherwise, or reads another history of the partition, the write fails with its first error.

At the end of the context of the first `Close`, or 10 s after its start, `Close` stops its reads for the installed owner. Each write that needs such a read then fails with its first error. The other writes of `Close` and the leave still go once, within the request timeout of the client. `Close` sends these writes one after the other. So during an outage it can take about one request timeout for each partition with a pending store.

### Consumer

`reader.NewIggyConsumer` delivers one message at a time through `Next`, the `Messages` iterator or a `Consume` handler. Under `CommitAfterProcessing`, a message from `Next` or `Messages` counts when you ask for the next message or call `Shutdown`. In `Consume`, the message counts only when the handler succeeds. A handler error ends `Consume` and leaves that message uncounted. `Consume` checks its context between messages, even within a batch.

Under every commit policy, `Shutdown` waits for an active `Consume` handler to return or the shutdown context to end. If the deadline expires first, the handler's message can be delivered again. On close, the reader flushes pending automatic commits or restores the `OnRead` close point. A group reader then leaves its group.

Inside a handler, call `Shutdown(ctx)` with the handler's context or one derived from it. The call returns immediately. Once the handler returns, `Consume` closes the reader and reports any close error, and a later `Shutdown` returns `nil` once that close finishes. With an unrelated context, the handler waits for itself until that context ends. Using `context.Background()` deadlocks and logs a warning after the close budget.

```go
options := iggcon.WaitPollOptions(5 * time.Second)
options.Commit = iggcon.AutoCommitPolicy(iggcon.DefaultAutoCommit())
consumer, err := reader.NewIggyConsumer(ctx, client, stream, topic, iggcon.NewGroupConsumer(group),
    reader.WithPollOptions(options))
if err != nil {
    return err
}
err = consumer.Consume(ctx, func(ctx context.Context, message reader.ReceivedMessage) error {
    return process(message.Message)
})
return errors.Join(err, consumer.Shutdown(context.WithoutCancel(ctx)))
```

### Geo consumer

`reader.NewIggyGeoConsumer` reads a [geo topic](../../core/server/docs/GEO_TOPICS.md#consumers) and its shadow topics as one consumer. Each topic has its own group of the same name, with its own offsets. The group must exist on the topic in this cluster, and the consumer creates it on the shadow topics. A `reader.GeoReceivedMessage` names the `Origin` of its message, and a `*reader.GeoReadError` the origin and the stream of the topic that failed, after which the consumer reads on.

```go
consumer, err := reader.NewIggyGeoConsumer(ctx, client, stream, topic, iggcon.NewGroupConsumer(group),
    reader.GeoOptions{Sources: reader.GeoSourcesBoth})
if err != nil {
    return err
}
defer consumer.Shutdown(context.WithoutCancel(ctx))
for message, err := range consumer.Messages(ctx) {
    var readError *reader.GeoReadError
    if errors.As(err, &readError) {
        // The consumer reads on after an error of one topic.
        log.Printf("read error: %v", readError)
        continue
    }
    if err != nil {
        return err
    }
    if err := consumer.Commit(ctx, message.Checkpoint); err != nil {
        return err
    }
}
```

`SendBinaryRequest` sends codes 106 and 109 as they are and refuses code 108. External implementations, wrappers and mocks of `contracts.Client` implement `PollMessages` with its options.

## Payload encryption

`client.WithEncryptor` encrypts the payload and the user headers of each message before `SendMessages` sends it, and decrypts them after `PollMessages` returns them. The server stores only ciphertext.

`iggcon.NewAes256GcmEncryptor` takes a 32-byte key, and `iggcon.NewAes256GcmEncryptorFromBase64` takes it in standard base64. Its output is the 12-byte nonce, then the ciphertext with its 16-byte tag, as the Rust SDK writes it. With the same key, each SDK reads what the other encrypts.

```go
encryptor, err := iggcon.NewAes256GcmEncryptor(key)
if err != nil {
    log.Fatal(err)
}
iggyClient, err := client.NewIggyClient(client.WithTcp(tcp.WithServerAddress(address)),
    client.WithEncryptor(encryptor))
if err != nil {
    log.Fatal(err)
}
```

Encryption adds 28 bytes to the payload and 28 to the user headers. A message that ends up above `iggcon.MaxPayloadSize` or `iggcon.MaxUserHeadersSize` fails the send with `errors.ErrTooBigMessagePayload` or `errors.ErrTooBigUserHeaders`. `SendMessages` sets the missing message ids in the batch it gets, so a second send of the batch keeps them.

A message that does not decrypt fails the poll with `errors.ErrCannotDecryptData`. With an encryptor, `PollMessages` refuses `iggcon.OnReadCommit()` with `errors.ErrInvalidConfiguration`, because the server would store the offset of a batch before the client decrypts it. A `reader.PartitionReader` and a `reader.IggyConsumer` cannot read through a client with an encryptor and fail with `errors.ErrFeatureUnavailable`.

## Testing

Unit tests need nothing running:

```bash
go test ./...
```

The end-to-end suite runs against a server at the address in
`IGGY_TCP_ADDRESS` and skips when that variable is unset. Start the server
with the encryption variables shown above, the stream option cases fail
without them:

```bash
IGGY_TCP_ADDRESS=127.0.0.1:8090 go test ./tests
```

Add `IGGY_TCP_TLS_ENABLED=true` to run the TLS cases against a server started
with `IGGY_TCP_TLS_ENABLED=true` and the certificate pair in `core/certs`.

The TCP suite in `tests/tcp_test` also needs the root credentials. It skips
when `IGGY_TCP_TLS_ENABLED` is `true`, because its client dials plaintext:

```bash
IGGY_TCP_ADDRESS=127.0.0.1:8090 IGGY_ROOT_USERNAME=iggy IGGY_ROOT_PASSWORD=iggy \
  go test ./tests/tcp_test
```

From the repository root, the integration harness builds a three-node fixture,
seeds messages, moves metadata leadership independently of the partition
primary, and runs the Go regression. It requires Go on `PATH`:

```bash
cargo build --bin iggy-server --bin iggy
cargo test -p integration given_split_primaries_when_go_group_ -- --ignored --test-threads=1
```

To use an existing fixture, set its coordinator address and topic. The test
expects eight messages per partition by default; override that with the
positive integer `IGGY_POLL_ROUTING_MESSAGES_PER_PARTITION` when needed:

```bash
IGGY_TCP_ADDRESS=127.0.0.1:20016 \
IGGY_POLL_ROUTING_STREAM=sdk-primary-routing \
IGGY_POLL_ROUTING_TOPIC=go \
go test ./tests -run TestE2E_SplitPrimaryPollsPreserveCoordinatorMembership
```

## Contributing

Before creating a pull request, please run [golangci-lint](https://golangci-lint.run/welcome/quick-start/) and fix any reported lint issues:

```shell
golangci-lint run
```
