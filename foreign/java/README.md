<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-darkbg.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg">
    <img alt="Apache Iggy" src="https://raw.githubusercontent.com/apache/iggy/refs/heads/master/assets/logo/SVG/iggy-apache-color-lightbg.svg" width="320">
  </picture>
</div>

# Java SDK for Apache Iggy

Official Java client SDK for [Apache Iggy](https://iggy.apache.org) message streaming.

_This is part of the Apache Iggy monorepo. For the main project, see the [root repository](https://github.com/apache/iggy)._

## Installation

These examples target server **0.9.0**. SDK `0.9.0` is on Maven Central and works with server `0.9.0`. The older `0.8.0` artifact speaks the previous TCP protocol and does not work with server `0.9.0`. Java 17 or newer is required.

Add the dependency to your project:

**Gradle:**

```gradle
implementation 'org.apache.iggy:iggy:0.9.0'
```

**Maven:**

```xml
<dependency>
    <groupId>org.apache.iggy</groupId>
    <artifactId>iggy</artifactId>
    <version>0.9.0</version>
</dependency>
```

See [Maven Central](https://central.sonatype.com/artifact/org.apache.iggy/iggy) for all published versions.

### Snapshot Versions

This checkout builds `0.10.5-SNAPSHOT`. After a snapshot is published, use the following configuration to resolve it from the ASF snapshot repository.

**Gradle:**

```gradle
repositories {
    mavenCentral()
    maven {
        url = uri("https://repository.apache.org/content/repositories/snapshots/")
    }
}

dependencies {
    implementation 'org.apache.iggy:iggy:0.10.5-SNAPSHOT'
}
```

**Maven:**

```xml
<repositories>
    <repository>
        <id>apache-snapshots</id>
        <url>https://repository.apache.org/content/repositories/snapshots/</url>
        <snapshots>
            <enabled>true</enabled>
        </snapshots>
    </repository>
</repositories>

<dependencies>
    <dependency>
        <groupId>org.apache.iggy</groupId>
        <artifactId>iggy</artifactId>
        <version>0.10.5-SNAPSHOT</version>
    </dependency>
</dependencies>
```

### Source checkout

The source checkout uses client protocol 0.12.5. Build it with a matching server. The client uses `GetPartitionEpochRoute` (command 110) when it negotiates epoch routing. With protocol 0.12.3, it uses `GetPartitionRoute` (command 105) for static routes.

`CommandCode.System.ATTACH_CONSUMER_SESSION` (code 14) was removed. Use `CommandCode.System.BIND_SESSION` (code 15), which requires the registered session's private bind secret. Auxiliary poll connections reuse that session instead of logging in independently.

Transport loss retains the logical identity and reconnect uses `BindSession`.
A definitive stale or unauthenticated bind reply permits a fresh Register, and
transient replies retain the identity. A stale-client eviction during the bind
is a lost connection, so the next connection binds the same session again. An
unauthenticated eviction during the bind ends the session.

With server 0.10.1-edge.2, a password change keeps the binary session that submitted it and ends the account's other sessions. Deleting or expiring a personal access token ends access for the sessions opened with it. A valid personal access token can open a new session after a password change. Logout, lease expiry and account deactivation also end session access.

A reply with status 30 (`STALE_CLIENT`) means that the server no longer attaches
the connection to the session. The client closes that connection, and the next
one binds the session again. A live session keeps its retained operations and
its group membership. An ended session gets a refused bind, and the client signs
in again with the remembered sign-in or stays signed out.

`RetryPolicy` limits one burst of redials after a connection loss. A failed heartbeat starts a new burst with a fresh budget. If the client loses its session and every sign-in attempt loses its connection, the burst ends with the client signed out. A successful heartbeat then starts a new sign-in attempt.

A logout or a rejected sign-in ends automatic sign-in. Both `disconnect()` and `close()` also stop the current redial burst. With `RetryPolicy.noRetry()`, the client stays signed out until the caller signs in.

An explicit sign-in ends the automatic sign-in as soon as it starts. It does not
wait for an automatic Register whose reply is late, and that reply cannot
replace the new session. If the explicit sign-in succeeds, it becomes the
automatic sign-in. If it fails, the client does not sign in again as the
previous user. While the explicit sign-in runs, a call that finds no signed-in
connection ends with 40 (`UNAUTHENTICATED`) at once.

After a logout, a refused automatic sign-in or a failed explicit sign-in, a call that needs a session fails with 40 (`UNAUTHENTICATED`) until the caller signs in again. A partition reader keeps retrying on 40 and resumes reading by itself after the next login. Before the first sign-in, such a call fails with `IggyNotConnectedException`.

After a password login, a committed password change or rename updates the credentials for automatic sign-in. It also updates the credentials that `login()` takes from the builder if they name the same user. A token login keeps its token for automatic sign-in.

During a token session, the client updates the builder credentials when the target name matches or a previous password login identified the target user ID.
For a password change by an unknown ID, the client checks the name with `getUser` in the background without delaying the reply.
If it cannot confirm the name, or if the change only renames an unknown ID, the builder credentials stay unchanged.
These rules apply to typed calls, `sendBinaryRequest` and `resolveOperation`. A rejected change leaves the credentials unchanged.

`sendBinaryRequestToReplica(code, payload, replicaId)` sends a raw command to one node of a cluster, named by the replica id that cluster metadata returns.

Each node answers non-replicated commands such as `GetStats` from its own state, so this reads the state of that node. Replicated commands, polls, fetches, deferred-request cancels, consumer-offset reads and session-control codes fail with `INVALID_COMMAND` before anything is sent.

An id that cluster metadata does not name fails with `INVALID_IDENTIFIER`. An unreachable node is retried until the request timeout, and a `NOT_PRIMARY` reply is returned rather than sent to another node. The HTTP client throws `IggyOperationNotSupportedException`.

## Quick Start

`Iggy.tcpClientBuilder()` handles the routing and the session for you. Over TCP and TCP/TLS, the client keeps the consumer group membership on the coordinator. It maintains one shared-session connection per advertised replica and multiplexes partition requests on those connections. With a one-node roster, the client dials the configured endpoint instead of the advertised one. This keeps a single node behind a port map or a port-forward reachable.

Start the server with the [example prerequisites](../../examples/java/#running-examples) and matching credentials. The following snippets show alternative clients. Close a blocking client with `close()` or an async client with `close().join()` when finished.

### TCP Client (Blocking)

```java
import org.apache.iggy.Iggy;

// Create and connect with auto-login
var client = Iggy.tcpClientBuilder()
    .blocking()
    .host("localhost")
    .port(8090)
    .credentials("iggy", "iggy")
    .buildAndLogin();

// Or build, connect, and login separately
var client = Iggy.tcpClientBuilder()
    .blocking()
    .host("localhost")
    .port(8090)
    .build();
client.connect();
client.users().login("iggy", "iggy");
```

### Connection String

`fromConnectionString` configures a TCP client from an `iggy://` connection string:

```java
// Blocking client
var client = Iggy.tcpClientBuilder()
    .fromConnectionString("iggy://iggy:iggy@localhost:8090")
    .buildAndLogin();

// Async client, with TLS and a custom CA certificate
var asyncClient = Iggy.tcpClientBuilder()
    .async()
    .fromConnectionString("iggy+tcp://admin:secret@iggy-server.example.com:8090?tls=true&tls_ca_file=/certs/ca.pem")
    .buildAndLogin()
    .join();
```

The connection string accepts `iggy://` and `iggy+tcp://` with `<username>:<password>` credentials and the
`tls` and `tls_ca_file` options, each at most once. `tls_ca_file` requires `tls=true`, and a string without `tls`
keeps the TLS setting already on the builder. Personal access tokens and other options are not supported yet
and are rejected with an `IggyInvalidArgumentException`.

### TCP Client (Async)

```java
import org.apache.iggy.Iggy;

// Create async client
var asyncClient = Iggy.tcpClientBuilder()
    .async()
    .host("localhost")
    .port(8090)
    .credentials("iggy", "iggy")
    .buildAndLogin()
    .join();

// Or with manual connect and login
var asyncClient = Iggy.tcpClientBuilder()
    .async()
    .host("localhost")
    .build();
asyncClient.connect().join();
asyncClient.users().login("iggy", "iggy").join();
```

### HTTP Client

```java
import org.apache.iggy.Iggy;

// Using URL
var httpClient = Iggy.httpClientBuilder()
    .blocking()
    .url("http://localhost:3000")
    .credentials("iggy", "iggy")
    .buildAndLogin();

// Using host/port
var httpClient = Iggy.httpClientBuilder()
    .blocking()
    .host("localhost")
    .port(3000)
    .credentials("iggy", "iggy")
    .buildAndLogin();
```

### TLS Support

Both TCP and HTTP clients support TLS:

```java
// TCP with TLS
var secureClient = Iggy.tcpClientBuilder()
    .blocking()
    .host("iggy-server.example.com")
    .port(8090)
    .enableTls()
    .tlsCertificate("/path/to/ca.pem")  // Optional custom CA
    .credentials("admin", "secret")
    .buildAndLogin();

// HTTPS
var secureHttpClient = Iggy.httpClientBuilder()
    .blocking()
    .host("iggy-server.example.com")
    .port(443)
    .enableTls()
    .credentials("admin", "secret")
    .buildAndLogin();
```

### Builder Options

The client builders support additional configuration:

```java
var client = Iggy.tcpClientBuilder()
    .blocking()
    .host("localhost")
    .port(8090)
    .connectionTimeout(Duration.ofSeconds(10))
    .requestTimeout(Duration.ofSeconds(30))
    .retryPolicy(RetryPolicy.exponentialBackoff())
    .credentials("iggy", "iggy")
    .buildAndLogin();
```

### Event Loop Threads

Each TCP client shares one event loop group across its replica connections. By default
the group has one thread. An application that opens many clients can instead register them all on
one caller-owned group. The clients never shut that group down. Close the clients first,
then shut the group down:

```java
var group = new MultiThreadIoEventLoopGroup(2, NioIoHandler.newFactory());

var producer = Iggy.tcpClientBuilder()
    .blocking()
    .eventLoopGroup(group)
    .credentials("iggy", "iggy")
    .buildAndLogin();
var consumer = Iggy.tcpClientBuilder()
    .blocking()
    .eventLoopGroup(group)
    .credentials("iggy", "iggy")
    .buildAndLogin();

// ... later
producer.close();
consumer.close();
group.shutdownGracefully();
```

Do not block in a completion callback. Callbacks run on the group's loops, so a blocked
callback stalls every client that shares the group.

### Shutdown Quiet Period

When a client closes, it shuts down the event loop group that it created for itself. Netty
waits for a quiet period of 2 seconds with no new tasks before the group stops, so each close
takes at least that long. If you open and close many short-lived clients, for example in tests,
set a shorter quiet period:

```java
var client = Iggy.tcpClientBuilder()
    .blocking()
    .shutdownQuietPeriod(Duration.ZERO)
    .shutdownTimeout(Duration.ofSeconds(5))
    .credentials("iggy", "iggy")
    .buildAndLogin();
```

To change the default for every client in the JVM, set the system properties
`iggy.tcp.shutdownQuietPeriodMillis` and `iggy.tcp.shutdownTimeoutMillis`, in milliseconds.
A value set on the builder overrides the property. These values do not apply to a group
that you supply with `eventLoopGroup(...)`.

### Version Information

```java
// Get SDK version
String version = Iggy.version();  // e.g., "0.9.0"

// Get detailed version info
IggyVersion info = Iggy.versionInfo();
info.getVersion();     // Version string
info.getBuildTime();   // Build timestamp
info.getGitCommit();   // Git commit hash
info.getUserAgent();   // User-Agent string for HTTP
```

### Resource Options

Streams, topics and users carry typed options. Create calls take an options value, updates send only the keys they change, and `reset` returns an updatable key to its server default.

```java
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.stream.StreamOptions;
import org.apache.iggy.system.OptionsScope;
import org.apache.iggy.topic.CompressionAlgorithm;
import org.apache.iggy.topic.TopicOptionKey;
import org.apache.iggy.topic.TopicOptions;
import org.apache.iggy.topic.TopicUpdate;

import java.math.BigInteger;
import java.security.SecureRandom;

byte[] key = new byte[32];
new SecureRandom().nextBytes(key);
var stream = client.streams().createStream("payments", StreamOptions.builder().encryptionKey(key).build());
stream.encryptionKeyFingerprint();  // the key itself is never returned

var streamId = StreamId.of(stream.id());
var topic = client.topics().createTopic(streamId, "orders", 1L, TopicOptions.builder()
    .compressionAlgorithm(CompressionAlgorithm.Gzip)
    .messageExpiry(BigInteger.valueOf(3_600_000_000L))
    .build());

client.topics().updateTopic(streamId, TopicId.of(topic.id()), TopicUpdate.builder()
    .name("orders-v2")
    .reset(TopicOptionKey.MESSAGE_EXPIRY)
    .build());

client.system().describeOptions(OptionsScope.Topic);  // keys, kinds, defaults and flags
```

The stream key is 32 random bytes. It travels inside the create request over the client's transport, so protecting it on the network is the job of TLS. The server stores it wrapped under its own key and never returns it, reads report only its source and fingerprints. Without a key, a server with encryption enabled generates one for the stream.

The typed builders refuse an update the server would refuse for its shape before anything is sent, with the server's error code. `raw(key, value)` and `rawReset(key)` reach keys this build has no field for, and the server decides whether they are allowed.

A geo topic also takes six durations in microseconds: `freshUploadInterval`,
`consumerOffsetUploadInterval`, `positionsPublishInterval`, `tombstoneGrace`,
`positionsResumeTimeout` and `longTermRewriteMaxInterval`. Each one overrides the server setting of
the same name on every node. Zero is a value for them, so the SDK sends it. On a geo topic, an
update can set them. An update cannot reset them. The server refuses them on a normal topic. When the
topic does not set a duration, a topic read returns an empty `Optional` for it.

Any topic, normal or geo, takes two byte sizes for its reads from the object store.
`readCacheSize` is the memory each node keeps for what the topic's reads fetch, divided between its
partitions, and zero keeps nothing. `readAhead` is the most bytes that readahead fetches in front of a
sequential reader, and zero turns readahead off. Zero is a value for them, so the SDK sends it. Left
unset, each node applies its `[tiered_storage]` setting of the same name, and a topic read returns an
empty `Optional`. An update can change them on any topic, geo included, but cannot reset them. They
and the six durations are the only options that an update can change on a geo topic.

### Metadata Changes

`getMetadataChanges` reads the node's change log: one record per public result of a committed metadata operation, such as a stream created, a topic renamed, a user's permissions changed or a session closed. A mirror keeps a cursor, asks for the records after it, and stores the returned `next` cursor. The call needs root or the global `manageServers` permission and works on blocking TCP, async TCP and HTTP.

```java
import org.apache.iggy.system.MetadataChangeGroup;
import org.apache.iggy.system.MetadataChangeStart;
import org.apache.iggy.system.MetadataChanges;
import org.apache.iggy.system.MetadataChangesQuery;

var query = MetadataChangesQuery.builder()
    .groups(MetadataChangeGroup.STREAMS, MetadataChangeGroup.TOPICS)
    .build();
while (true) {
    MetadataChanges page = client.system().getMetadataChanges(query);
    switch (page.status()) {
        case OK -> {
            page.records().forEach(record ->
                System.out.println("op " + record.op() + " by " + record.actorUserId() + ": " + record.kind()));
            if (page.next().isPresent()) {
                query = query.withStart(MetadataChangeStart.after(page.next().get()));
            }
            if (!page.hasMore()) {
                Thread.sleep(1000);
            }
        }
        case BEHIND -> Thread.sleep(100);
        default -> query = query.withStart(rebuild(client, query.groups()));
    }
}

// Pages the current state, then returns the position to follow from.
static MetadataChangeStart rebuild(IggyBaseClient client, List<MetadataChangeGroup> groups)
        throws InterruptedException {
    var query = MetadataChangesQuery.builder()
        .start(MetadataChangeStart.current())
        .groups(groups)
        .build();
    while (true) {
        MetadataChanges page = client.system().getMetadataChanges(query);
        switch (page.status()) {
            case OK -> {
                page.items().forEach(item -> System.out.println(item.group() + ": " + item.body()));
                if (page.currentPageToken().isPresent()) {
                    query = query.withStart(MetadataChangeStart.current(page.currentPageToken().get()));
                } else if (page.next().isPresent()) {
                    return MetadataChangeStart.after(page.next().get());
                } else {
                    query = query.withStart(MetadataChangeStart.current());
                }
            }
            case BEHIND -> Thread.sleep(100);
            default -> query = query.withStart(MetadataChangeStart.current());
        }
    }
}
```

`EXPIRED` means the log no longer holds the history after the cursor, and `RESET` means the cursor belongs to another history, for example after the data directory was rebuilt. Either way the mirror rebuilds from current state pages and then follows the changes after the anchor they return.

Current pages need the parent groups of every selected group, for example `TOPICS` with `STREAMS`. Keep a rebuilt state private until a change page answers `OK` with `hasMore()` false and a `headOp()` at or above the last current page's.

A cursor's `toString()` is its `mc1_` text, which `MetadataChangeCursor.parse` reads back, so a mirror can store it. A query the rules refuse fails with an `IggyValidationException` for invalid command before anything is sent, and a record of a kind this SDK does not know arrives as `MetadataChangeBody.Unknown` or `MetadataChangeBody.UnknownJson`.

### List Pages

`getStreams`, `getTopics`, `getConsumerGroups` and `getUsers` return a whole list. Over TCP, each of them reads the list in pages of at most 1,000 items, so the result is not one consistent read. All pages share the sign-in and the request timeout of the call, so a new sign-in during the walk fails it. An entity that someone creates or deletes during the walk can appear or not appear. The walk fails with `IggyMalformedResponseException` when the server answers the page cursor it was sent.

Over HTTP, they read the whole list in one reply. The server builds that reply from pages of 1,000 items, so it is not one consistent read either.

`getStreamsPage`, `getTopicsPage`, `getPartitionsPage`, `getConsumerGroupsPage` and `getUsersPage` return one page. The page methods of streams, topics, consumer groups and users take a `NamedPageQuery`, which holds a `PageQuery` and an optional name. `getPartitionsPage` takes a `PageQuery`, which has no name. To read the next page, send the same query with the `next()` of the page as its cursor. A page can be empty and still have a `next()`.

```java
import org.apache.iggy.system.NamedPageQuery;
import org.apache.iggy.system.Page;
import org.apache.iggy.system.PageQuery;
import org.apache.iggy.stream.StreamBase;

NamedPageQuery query = new NamedPageQuery(PageQuery.builder().build());
while (true) {
    Page<StreamBase> page = client.streams().getStreamsPage(query);
    page.items().forEach(stream -> System.out.println(stream.id() + " " + stream.name()));
    if (page.next().isEmpty()) {
        break;
    }
    query = query.withCursor(page.next().get());
}
```

`order` selects `PageOrder.ID` or `PageOrder.CREATED`, and `descending` reverses it. The `name` of a `NamedPageQuery` keeps the entries whose name holds the text, case-sensitive. For example, `new NamedPageQuery(PageQuery.builder().build(), Optional.of("orders"))` reads the entries whose name holds `orders`.

The client refuses a query that breaks the page rules with an `IggyValidationException` for invalid command, before it sends anything. Examples are a limit outside 1 to 1000 and a name that is empty or longer than 255 bytes. A `PageCursor` prints and parses as the `pg1_` text form that the HTTP API and the CLI use. The client does not read the bytes of a cursor. The server refuses a cursor that it cannot use, also with invalid command.

## Polling

The SDK reads messages at three levels: a poll of one partition, a partition reader that reads many partitions in batches, and a consumer that hands over one message at a time. All three take `PollOptions`, whose `CommitPolicy` decides who stores the consumer offsets.

### Poll one partition

`pollMessages` with a partition and `PollOptions` lets the server hold the request until messages arrive. It waits up to `maxWait` for `minCount` messages and returns at most `count` messages and `maxBytes` of records. The request ends after `maxWait` plus 10 s.

```java
import org.apache.iggy.message.CommitPolicy;
import org.apache.iggy.message.PollOptions;

// Defaults: 1000 messages, no wait, 1 message, 1 MiB, nothing stored.
var options = PollOptions.waitFor(Duration.ofSeconds(5))
    .withCount(100)
    .withCommit(CommitPolicy.onRead());

PolledMessages polled = client.messages()
    .pollMessages(streamId, topicId, 0L, Consumer.of(1L), PollingStrategy.next(), options)
    .get();
```

`CommitPolicy.manual()` (the default) stores nothing, and the application stores a `Checkpoint` with `storeConsumerPosition` and deletes the offset of its partition with `deleteConsumerPosition`. `CommitPolicy.onRead()` makes the server store the offset of the last message it returns as part of the read, in one round trip. While the primary stays up a message is delivered at most once. A failover before the store replicates can deliver the last batch again.

A poll of one partition refuses `CommitPolicy.auto(...)` with `INVALID_CONFIGURATION` (2), because it has nothing to count. A reader and a consumer accept it.

A first message larger than `maxBytes` comes alone in the reply, up to the largest message size. A `Last` poll of more than one message whose first message is larger than `maxBytes` fails with `INVALID_SIZE_BYTES` (80). Every reply limit of the client holds the largest message, and `maxVsrFrameSize` refuses a frame that cannot.

`PolledMessages.checkpoint()` and `checkpointAt(index)` name the position after a message, with the history of its partition. `continuation()` is the strategy after the last message, bound to its partition, and a poll or a seek of another partition refuses it with `INVALID_COMMAND` (3).

A cancel of a poll with `OnRead` stops it on the server and waits for its reply: the server answers `TRANSIENT_NOT_ACCEPTED` (58) when the cancel won and nothing was stored, or with what it read and stored. Until then the poll blocks its partition: an offset store or another progress poll of the partition fails at once with `PARTITION_LANE_BLOCKED` (14009) naming the poll, and the reply lifts the block. Without a reply by the deadline of the poll, its outcome is unknown, as below.

If the reply of such a poll is lost, or the server refuses it with a status that does not prove that nothing was stored, the server can have stored its offset. The call fails with `FETCH_PROGRESS_UNCERTAIN` (14010), whose `getOperationId()` names the poll.

Every later poll with `OnRead` and every offset store or delete of that partition on this client then fails with `PARTITION_LANE_BLOCKED` (14009) naming the same operation, also after a reconnect and a new sign-in, until `abandonOperation(id)` releases it. The next `Next` poll then starts after what the lost poll stored. A close waits for the reply of each pending poll with `OnRead`, and the blocking client does not stop such a poll on an interrupt.

`disconnect()` drops the connections without waiting, so a poll with `OnRead` that still waits fails with 14010, and `connect()` with a sign-in continues the client.

### Partition reader

A `PartitionReader` reads the partitions of a topic in batches. It groups the partitions by their primary and reads each group with one request, puts the partitions that a read served last at the end of the next one so a busy partition does not starve the others, regroups after a primary moves, keeps a prefetch, and stays usable after an error.
The reads go on with the last good groups while a regroup runs and after it fails, and a failed regroup runs again after the retry interval. A partition whose read a primary refused with `NOT_PRIMARY` waits for the next regroup.

The effective `prefetchMessages` and `prefetchBytes` budgets each hold at least 32 full batches. With the default options, a reader reads ahead up to 32,000 messages and 32 MiB. At most 32 reads of one reader run at once, probes included.

The prefetch slots that the groups leave free spread the partitions whose last read ended before their head over reads of their own, each with the whole `count` and `maxBytes`, while the quiet partitions of a group share the one read that may wait. Under `OnRead` every read stores, so a group holds one read that may wait at a time, and a waiting `next()` fills the free slots with the backlogged partitions, one committing read per partition.

A standalone consumer names its partitions. A consumer group reader joins its group, follows its assignment, and leaves the group on close. If a join or the leave ends with an unknown outcome, the reader abandons it, so the later metadata writes of the client go on. Such a first join fails `build()` at once, and the next `build()` can join. If that join landed, the server keeps the member until the session of the client ends.

If the group loses the member, for example with a lost session, the reader joins again. This is not a new assignment, so a partition that stays assigned keeps its state. Until a read names the new owner, each store of the reader names owner generation 0, which the server binds to the installed owner.
The server binds owner generation 0 only to an owner that it installed at or below the metadata op of the write. So such a store keeps the incarnation of its read and names at least the op that the client saw committed.

The server refuses a poll, offset store, delete, or lookup with incarnation 0 with `HistoryUnavailable`. So the client sends a poll, store, or delete whose context has incarnation 0 with the incarnation of the partition route. It fills the incarnation once and keeps the owner and op of the context, so every attempt names the same history.
A request without a context takes the whole context of the route, and so does a lookup. A context that is all zero counts as no context, for example in a seek before the first read of a partition.

The server can refuse a store or delete because another member owns the partition. If the partition is still assigned, the reader then reads it once, without a store and without a wait. That read uses only the context of its reply, so a message that does not decode cannot fail it. If that read serves the incarnation of the write, the write goes once more with the owner and op of that read. Otherwise, and for a partition that left the assignment, the refusal stands.
The reader retries a transient refusal of that read after the retry interval. If such a read goes over the poll quota of the server, the server refuses the whole request, and the reader retries that refusal too.

A seek write and an automatic store run in the background, so `closeAsync()` ends the retry of their read, and their refusal stands. A `commit()` retries until its caller cancels the future, its 10 s owner-read budget expires, or `closeAsync()` starts. Then the refusal stands: the commit fails with it and sends no further store.
The writes of `closeAsync()` itself retry until a cancel of the future of the first `closeAsync()`. They retry for at most 10 s after the close started. Then the refusal stands, and each write of the close that was not sent yet still goes once, bounded by the request timeout.
Under `Auto`, the close sends pending stores concurrently (up to 16 in flight), each bounded by the request timeout of the client. Under `OnRead`, rollback writes still run one partition at a time. A read in flight at that point can still get an answer, but that answer leads to no write.
The leave and the stop of the reader still run. A later `closeAsync()` waits for the end of the close, and a cancel of it does not end the close. The blocking reader turns an interrupt into such a cancel, and so does `close()` of the async reader. A cancel of `IggyConsumer.shutdown()` cancels its close.

```java
PartitionReader reader = client.reader(streamId, topicId, Consumer.of(1L))
    .partitions(List.of(0L, 1L, 2L))
    .start(PollingStrategy.first())
    .options(PollOptions.waitFor(Duration.ofSeconds(5)))
    .build()
    .get();
PolledMessages batch = reader.next().get();
reader.commit(batch.checkpoint().orElseThrow()).get();
reader.closeAsync().get();
```

`next()` returns the next batch of one partition, never empty, in offset order within one generation of the partition: from its first read, from each `seek`, and from each new assignment. A cancelled `next()` leaves its batch in the reader. Once the reader is closed, `next()` fails at once.
A fetch takes only an offset or `Next`. So the reader first polls a timestamp or `Last` position without a store, for one message or for the count of the reader, and then reads from the first message of that poll. Without a message, it polls again after the retry interval. The default wait of a reader is 5 s. The futures of a reader complete on its own thread, so a callback must not block.

- `Manual`: `commit(checkpoint)` stores the offset of a delivered checkpoint, forward only within a generation. A commit at or below the highest offset stored successfully in that generation completes with success without sending a store, and concurrent commits on one partition serialize and merge so a lower commit cannot move the stored offset below a store that succeeded. A store whose outcome stays unknown fails the commit, and the reader releases it in the client, so a retry can store.
- `OnRead`: the server stores each read, and the reader reads only for a waiting `next()`. After a read whose reply was lost, the reader abandons it and reads that partition again after its retry interval. That read starts after what the lost read stored, so the reader reads those messages again without a store and delivers them first.
  If the partition no longer holds a part of that range, for example after retention, `next()` fails once with `FETCH_PROGRESS_UNCERTAIN` (14010). Its `ReadException` names that part in `lost()`, its first and last offset, and the reader reads on after it. A partition that leaves before the reader read such a range again reports it the same way.
  A partition that stops before the reader read such a range again also reports it the same way. The reader then hands over the batch after the range, and then reports the error that stopped the partition. `HISTORY_UNAVAILABLE` (87) for the read of such a range stops the partition too, because that read names the history of the range. The report of a lost range itself needs no `seek`.

  Only a lost read explains a read that starts past the expected offset: without one, the application or another session stored that offset, and the reader delivers from there. A partition that leaves the assignment still hands over the reads that the server stored for it.
  The close never moves back the offset of a partition that left. After the handoff, the server refuses that store, and during the handoff, a stored offset below the last served one blocks the handoff. So the batches of a left partition that the application did not take before the close are lost for the group.

  `closeAsync()` moves the offset of each partition with undelivered batches, or with a lost or undecoded read, back to its last delivered message. A partition that delivered none moves before its first undelivered batch. If that batch starts at offset 0 and the server holds an offset, the close deletes it.

  After a seek write with an unknown outcome, the close restores the offset from before that write until a batch arrives. It stores that offset again, or deletes the offset when there was none. A delivered message or a lost read from before that write decides instead, also a read that the close cancels.
  But if the partition took its start without a stored offset, only a delivered message or such a cancelled read decides, and otherwise the close deletes the offset, so a restart takes the start again. A batch of an earlier assignment decides nothing. A store or delete of the close whose outcome stays unknown fails the close, which releases it in the client for a later reader.

  With `OnRead`, the start applies only to a partition without a stored offset. A partition with one resumes after it, also at each new assignment of a group member. `First` then reads as `Next`. A seek moves the stored offset.

  With `OnRead`, the server stores the offset of each read before the application takes its batch. A crash, or a reader that stops without `closeAsync()`, loses the batches that the reader held: up to the effective budget, which holds at least 32 batches. `Auto` or `Manual` commit stores offsets after delivery instead.

  `seek` to an offset above 0 stores the offset before it, which moves the server position. A read never moves the stored offset back. So if the server holds an offset, a seek to offset 0, also by `First`, deletes it. A seek to a timestamp first reads its first message without a store, then seeks to the offset of that message. Without such a message, it stores nothing. `Last` and `Next` store nothing.

  A seek waits for each committing read in flight of its partition, also one of an earlier assignment, until the client released it. It also waits for an earlier seek of the partition.
  A cancel before the first write stops the seek, and a seek cancelled while it waits sends no request. After that write, the seek ends in the background, and a later seek and `closeAsync()` wait for it. A failed write there is logged as a warning. A write whose outcome stays unknown fails the seek, and the next read reads again what that write could skip.

  If the partition has not read yet, the seek first looks up the stored offset, so the next read still starts after it. It writes first and moves the partition only once its writes succeed, and the partition starts no read meanwhile. A failed write fails the seek and leaves the position and the queued batches of the partition as they were.
  A seek that waits when `closeAsync()` starts still runs, unless its caller cancelled it: its writes then go before the rewind, and a refused write fails the seek, or the close. `commit` and `mark` are refused.
- `Auto(AutoCommit)`: the reader counts each batch as `CommitAfter` says (`PROCESSING` at the next `next()` or the close, `DELIVERY` when `next()` returns it, `MARKED` on `mark(checkpoint)`), and stores the latest counted position at its `interval`, on its `every` event, before a rebalance takes a partition away, and on close.
  Manual `commit(checkpoint)` calls and automatic stores on one partition share one forward-only record of the highest offset stored successfully within a generation and serialize one at a time, so neither moves the offset below a store that succeeded and a lower commit completes with success without sending a store.
  A message that counts after its partition left the assignment is stored at once, and the server takes that store until it hands the partition over.
  A refused store of such a partition goes again, and the close fails while it is still not stored.
  A store whose outcome stays unknown is released in the client, so the next store of the partition goes through. `AutoCommit.defaults()` stores every 10,000 messages or 5 s after processing.

A `ReadException` names its partition. `HISTORY_UNAVAILABLE` (87) stops a partition until `seek` when its position came from an earlier read of a history that is gone. `TIERED_READ_FAILED` (96) stops a partition until `seek` at the first refusal: the object store refused the read of tiered data for a reason that a retry does not change, so neither the reader nor a poll sends the request again.

A message that does not decode arrives as a `ReadException` whose `skip()` is the continuation after it, after a batch with the messages before it, and the partition stops until a `seek`.

The exception carries the bytes the server served for it: `record()` is the message frame as received (its header, payload and user headers) or, when the framing of the section is malformed, the remaining bytes of the section from where decoding stopped.

`offset()` is the offset of the message when its frame decoded and a later check failed, empty for malformed framing.

A lasting refusal usually doubles the wait between attempts and stops its partition after six in a row.

While the client is signed out, the reader retries `UNAUTHENTICATED` (40) at the configured retry interval. It reports an error after six consecutive refusals and keeps at most one unread sign-in error per partition and generation. Reading resumes after the next login without a `seek`.

The server can refuse a read because another member owns the partition (`CONSUMER_GROUP_PARTITION_NOT_OWNED`, 5009). This is no leave, because a new session and a move away and back look the same.
The partition keeps its position and what the close needs, and asks for its assignment. From then on, it names owner generation 0 instead of each owner that it saw up to that refusal. After the n-th such refusal in a row, it reads again after the retry interval times 2^(n-1), at most 32 times the retry interval. Only a leave that the assignment shows drops that state. The sixth such refusal in a row is reported once without a stop, and the count starts again.
After a lost membership, as after a lost session, the count also starts again, and the partition reads at once.

The blocking client builds a blocking reader with `org.apache.iggy.client.blocking.reader.PartitionReader.build(client.reader(...))`, whose `next(Duration)` returns empty at its timeout and keeps the batch for the next call.

### Consumer

An `IggyConsumer` hands over one message at a time from a reader. Under `Auto` with `PROCESSING`, a message counts when the next one is asked for, or after its handler succeeds in `consume`. A handler that fails leaves its message uncounted and ends `consume` with its error. During a `seek`, the consumer holds the messages of its partition back. A seek that moves drops them, and a failed one hands them over.

When a partition leaves the assignment or the membership is lost, the consumer drops its held messages under `Manual` and `Auto`, and still hands them over under `OnRead`. After a lost membership the reader reads again from the stored offset once a sync grants the partition.

If cancellation, a timeout or external completion ends `next()` before the consumer claims the result, the next call can still receive the message or read error. The consumer cancels an idle read. Once the consumer claims a result, `cancel()` returns `false` and a late timeout leaves that result intact. `orTimeout()` returns the same future.

```java
IggyConsumer consumer = IggyConsumer.build(client.reader(streamId, topicId, Consumer.group(groupId))
        .options(PollOptions.waitFor(Duration.ofSeconds(5)).withCommit(CommitPolicy.auto())))
    .get();
consumer.consume(message -> process(message.message())).get();
consumer.shutdown().get();
```

`shutdown()` stops a running loop after its current handler, counts the last message under `PROCESSING`, stores, moves offsets back under `OnRead`, and leaves the group.

### Offset management

`lastStoredOffset(partitionId)` returns the offset that a partition reader last stored for a partition, or empty if there is none. `IggyConsumer` and the blocking reader have the same method, and `partitions()` lists the partitions to ask for. `0.10.0` does not have this method.

The commit policy decides what changes the value:
| Event | `lastStoredOffset` value under `Manual` or `Auto` commit policies | `lastStoredOffset` value under `OnRead` commit policy |
| --- | --- | --- |
| Initializing | Empty, even when the server holds an offset. The reader keeps the value in memory and never loads it from the server, so after a restart the value is empty until the reader stores again. `client.consumerOffsets().getConsumerOffset(...)` reads the offset that the server holds | Empty, as under `Manual` or `Auto` |
| A read returns messages | No change. Reading does not commit an offset | Equals the offset of the last message that a committing read returned. The server stores it as part of the read, before the reader hands you the messages. The server never moves its offset back, so after a read of messages that the server already stored past, the value is the end of that batch, below the offset of the server. For example, a read of offsets 5 to 8 while the server holds 9 gives 8, and the server keeps 9. A read without a commit, such as the read of a gap after a lost read, leaves the value unchanged |
| Manual or Auto commit | <ul><li>Equals the offset of the last store that the server accepted: the checkpoint you pass to `commit(checkpoint)`, or, under `Auto`, the offset that the reader commits for you.</li><li>Within one generation of the partition the stores only move forward, so the value is the highest offset stored in that generation.</li><li>Commits that wait behind a store in flight become one store of the highest of their offsets. For example, commits of offsets 5 through 10 all succeed, and the value is 10.</li><li>A commit of a checkpoint that the reader did not deliver in the current generation, or of an offset at or below the highest offset stored in that generation, completes without a store and leaves the value unchanged.</li><li>A seek starts a new generation, so a commit of a message delivered after it can store below the value, and the value moves back to it.</li></ul> | No change. `commit(checkpoint)` is refused and there is no automatic commit, because the read already stored the offset |
| Seek to offset 0 or `first()` | No change | Empty, because no message comes before offset 0 |
| Seek to an offset above 0 | No change | Equals the offset just before the target. A seek to 10 gives 9 |
| Seek to a timestamp | No change | Works like a seek to the offset of the first message at or after that time. No change if there is no such message |
| Seek to `last()` or `next()` | No change | No change |
| Close | `Manual`: no change, because close commits nothing. `Auto`: equals the offset that close commits, for the latest message that counts under `CommitAfter` | <ul><li>If a seek still waits for a read in flight when close starts: close runs the seek and does not move the partition back, so the value is the one that the seek gives. If the seek fails, the cases below apply.</li><li>If the reader handed you every batch it read: no change.</li><li>If it handed you some messages of the partition but not all: equals the offset of the last message handed to you.</li><li>If it handed you nothing from the partition: equals the offset before its first batch that was not handed to you.</li><li>If that batch starts at offset 0, or close looks up the stored offset and the server holds none: empty. Close deletes the stored offset when the server holds one.</li><li>If the partition left the assignment: no change, because close moves back only the partitions that the reader still reads.</li></ul> |

Some rules hold for every event:

- Stores and deletes by other members, other readers or other sessions do not change the value, and neither do the calls of `client.consumerOffsets()`, such as `storeConsumerPosition` or `deleteConsumerOffset`. A partition that leaves the assignment and comes back keeps its earlier value until it stores again.
- A store, delete or seek write that the server refuses leaves the value unchanged. For example, under `OnRead` a seek to offset 100 of a partition whose last message is at offset 50 fails, because the server refuses to store 99, and the value stays.
- The value includes a store before the future of the store completes. When `commit(checkpoint)` completes, or when `next()` returns a batch under `OnRead`, the value already includes it. Under `Auto` the reader stores in the background, so the value changes after `next()` returns.
- Under `OnRead`, a cancel of a seek stops the seek only before its write goes out. After that, the write goes on, and the value changes if the write succeeds.
- A store with an unknown outcome or a cancelled read leaves the value unchanged. A delete with an unknown outcome empties it, and so does a lost read or a seek write with an unknown outcome when the value is the offset before the next read of the partition.
- Under `OnRead` the value can be ahead of the batches handed over, because each read stores the end of its batch before the reader hands that batch over. The server answers such a read before it replicates the offset, so a failover of the primary can lose that offset (see [Deferred reads and recovery](#deferred-reads-and-recovery)).

### Geo topic with its shadow topics

`withShadows()` on the reader builder of a consumer group reads a geo topic and the shadow topic of each other datacenter as one `IggyGeoConsumer`. It joins a group of the same name on each topic, so offsets stay per log. The topic in this cluster needs the group before the build, and the consumer creates the group on a shadow topic that has none. A change of the reader builder after `build()` reaches no topic.

```java
IggyGeoConsumer consumer = client.reader(StreamId.of("orders"), TopicId.of("payments"),
                Consumer.group(ConsumerId.of("billing")))
        .options(PollOptions.waitFor(Duration.ofSeconds(5)).withCommit(CommitPolicy.manual()))
        .withShadows()
        .build()
        .get();
while (running) {
    GeoReceivedMessage received;
    try {
        received = consumer.next().get();
    } catch (ExecutionException error) {
        // A GeoReadException of one topic: the consumer reads on.
        continue;
    }
    // received.origin() tells where the message was written.
    process(received.message());
    consumer.commit(received.checkpoint()).get();
}
consumer.shutdown().get();
```

- The consumer finds the shadow streams of `orders`, such as `__shadow_dc-b_orders`, by `shadow_origin` and by name, and reads their topic `payments`. It lists the streams again every `discoveryInterval` (5 s by default): it starts to read a shadow topic that appears later without a restart, and stops reading one that is gone.
- `origin()` is the `shadow_origin` of the shadow stream, or `GeoOrigin.local()` for the topic in this cluster, whose origin a client cannot read. Order holds within one origin and partition only. A topic that is slow or has no messages does not hold back the others.
- `sources(GeoSources)` chooses the topics: `BOTH` (default), `LOCAL_ONLY` or `SHADOWS_ONLY`.
- An error of one topic fails `next()` with a `GeoReadException` that names its origin, and the other topics are read on. A shadow topic that cannot be opened is reported once and tried again later. `seek(origin, partition, start)` moves a partition of one topic.
- A message counts in its topic only once `next()` yields it. `shutdown()` stores nothing past the messages that the consumer read and did not yield, and a failed `seek` keeps them. Once a message is on its way to the future of `next()`, a cancel or a timeout of that future returns false, and the future completes with the message.
- The futures of `next()` and `build()` complete on the thread of the consumer, which serves every topic, or on the thread that calls `next()`. A callback must not block: run blocking work with an async variant such as `thenApplyAsync` on an executor of the application.
- `build()` refuses a standalone consumer, a group named by its id, and a transport that cannot list the streams. When it reads the topic in this cluster, it refuses a topic that is not a geo topic and a stream that is itself a shadow stream. The HTTP client has no reader.

### Transport notes

The TCP client multiplexes deferred polls with other requests on its shared connections and routes them to the partition primary. Up to 64 deferred requests can be in flight per client, and further ones wait for a slot within their request timeout.

A server capacity refusal (`DEFERRED_POLL_CAPACITY_EXCEEDED`) backs off, and if it lasts until the deadline, the call fails with `DEFERRED_POLL_CAPACITY_EXCEEDED` (90). A deferred poll of a consumer group must name its partition, a reader reads the whole assignment.

The HTTP client sends a poll that stores its offset as a `POST` to `.../messages/deferred`, which no proxy or client library resends, and a poll that stores nothing as a `GET`. If the answer of a storing poll is lost after the request went out, or the server refuses it with a status that does not prove that nothing was stored, the call fails with `FETCH_PROGRESS_UNCERTAIN` (14010), whose `getOperationId()` names the poll on this client.

Every later poll that stores its offset or starts at it (`Next`), and every offset store, of that partition on the client then fails with `PARTITION_LANE_BLOCKED` (14009) naming the same operation, until `abandonOperation(id)` releases it. The block covers the stream and topic as the call spells them, and any spelling of a call that carries the context of the same partition incarnation, for every consumer.

A call that spells the stream or topic differently and carries no context does not see it. Such polls of one partition take turns, so a second one waits for the first and then meets its block. A timeout or transport failure before the request can be sent reports `TRANSIENT_NOT_ACCEPTED` (58).

The HTTP client accepts a plain consumer only, because the server refuses a consumer group over HTTP. An interrupt of the calling thread ends a poll that stores nothing, also while it waits for the reply headers.

The HTTP client sends a poll or an offset store whose context is all zero without a context. It sends any other context as it is, so the server refuses a context with incarnation 0 with `HISTORY_UNAVAILABLE` (87). An HTTP delete carries no context, so `deleteConsumerPosition` over HTTP deletes the offset of the partition that the server holds.

## Exception Handling

The SDK's custom exception types inherit from `IggyException`. When you join a failed future, the cause can come back inside a `CompletionException`. The HTTP client's `close()` method declares `IOException`. Handle these two boundaries as well as the specific SDK errors.

The HTTP client treats 503 `relay_refused` through Apache HttpClient's ordinary 429/503 retry strategy.
A 507 with error `FREE_SPACE_RESERVE_REACHED` (4109) is a send that the partition primary refused for its free-space reserve, so the partition committed nothing of it.
The client sends it again after a pause that doubles from 50 ms up to 1 s, until a resend would start past the request timeout, 30 s when none is set or it is zero.
A topic in the `geo` mode stores the batch in the object store before the reserve check, so an origin recovery with `[geo] recover_unproven` can take back the refused batch and its resend.
A 507 without that error is not the server's, because a proxy can answer 507 after the server stored the send, so the client does not resend it and throws `TRANSIENT_NOT_COMMITTED` (57).
That behavior does not provide retained-operation recovery over HTTP. A `pollMessages` with auto-commit is the `POST` above, which the client never sends again after the request may have reached the server, and whose unknown outcome fails with `FETCH_PROGRESS_UNCERTAIN` (14010).

On a multi-node cluster, an HTTP call often reaches a node that is not the
partition primary. For message sends, polls and consumer offset calls, that
node relays the call to the primary. The relay needs identical `http.jwt`
secrets or `cluster.auth` on every node. Without that key material, these calls
answer 503 with code 58. See
[HTTP routing and backpressure](../../core/server/README.md#http-routing-and-backpressure).

### Retained TCP operations

Receipt access follows the server's [session and revocation policy](../../core/server/README.md#sessions-and-retry-receipts).
An unresolved operation cannot recover its receipt after its original session
ends, even after a new login or account reactivation. A fresh send can duplicate
that operation.

Each node counts the messages in its stream, topic and system stats. After a
successful send, a node that is not the partition primary shows the new count
only after the next prepare or commit broadcast. When no other write follows,
this delay is at most `cluster.commit_busy_heartbeat_interval` (500 ms by default).
See [metadata freshness and counters](../../core/server/README.md#metadata-freshness-and-counters).

Replicated mutations serialize within their metadata or partition lane. If a sent mutation's
outcome cannot be established, `IggyOperationException` carries
`IggyErrorCode.OPERATION_UNCERTAIN` and its exact operation ID. A later mutation in the same
lane returns `LANE_BLOCKED` with that ID. Unrelated partitions and pure reads continue.

Only a reply that refuses a sent mutation, or a committed result for it, settles it. A lost
connection, an eviction or a malformed reply leaves it uncertain. After a lost connection, a
stale-client eviction or a malformed reply, the call replays the same request on a new
connection within its deadline. If the server refuses to bind the session again, the client
registers a new session and drops the operation.

A call that loses its connection before it sends its request, or that cannot open one, waits for a connection within its deadline. If no connection carries it by then, the call ends with 58 (`TRANSIENT_NOT_ACCEPTED`). A poll, a fetch or a send to a partition that the server refuses with 58 is sent again within the same deadline, after a pause that is a random time up to a ceiling. The ceiling doubles from 50 ms to 1 s over the refusals of one call.

An eviction and a reply can carry the same status, for example 30 (`STALE_CLIENT`) or 40
(`UNAUTHENTICATED`). Only the eviction is a lost connection, so the call does not replay a
request that a reply refused. A refused first attempt ends with that error. After an earlier
sent attempt without a proved reply, the call ends with `OPERATION_UNCERTAIN`.

Both blocking and async TCP clients expose `resolveOperation(operationId, timeout)` and
`abandonOperation(operationId)`. Resolve reuses the original request bytes and returns the
response body, or the proved business error. A resolve that finds a replay of the same operation
running waits for it within its own timeout. If that wait runs out, the resolve fails with
`OPERATION_UNCERTAIN`. Java `long` preserves all 64 operation-ID bits, including negative values.
When you display an ID, use `Long.toUnsignedString(operationId)`.

The client keeps the proved outcomes of its last replays, up to the operation count of
`.pendingOperations`. A later resolve returns the same outcome without a request, also after a
session reset. Abandon releases local retention and frees the pending operation slot at once. It
does not cancel or undo server work. A running replay keeps the lane until the replay ends, so a
later mutation in that lane waits for it. That replay still keeps the outcome that it proves.
`OPERATION_NOT_RETAINED` provides no evidence that the original mutation was uncommitted. It
means that a session reset or an abandon came before a proved outcome, or that the proved outcome
aged out. Do not resend it automatically.

The TCP builders accept `.pendingOperations(count, bytes)`, defaulting to 256 mutations
and 64 MiB across active and retained frames. Admission waits within the call's existing
deadline; an oversized frame fails locally. Cancellation removes only the caller's waiter.
A mutation already sent may remain retained. The byte limit counts admitted frozen frames and
writer references; API input snapshots and queued serialization buffers are outside this limit.

Polls with `OnRead` and `Next` polls use a temporary partition ordering barrier. Their success
acknowledges local admission, not replicated offset durability. For a `Next` poll that stores nothing, code 57, a lost or
malformed reply, or an eviction ends the call with code 57. For a poll with `OnRead` they end it with
`FETCH_PROGRESS_UNCERTAIN` (14010), because the server can have stored its offset. Either way the call releases the
barrier, and these polls are never retained or replayed after uncertainty. Explicit non-admission (58 or 89) may retry
within the same deadline.

## Examples

See the **[Java Examples](../../examples/java/)** directory for runnable applications demonstrating the SDK:

- **GettingStartedProducer**: synchronous message production with batch sending
- **GettingStartedConsumer**: synchronous consumption with polling loops
- **AsyncProducer**: non-blocking batch production with concurrent request submission
- **AsyncConsumer**: async consumption with backpressure and error recovery

The examples README describes blocking and async clients, CompletableFuture patterns, and thread pool management.

For Apache Flink integration, see the [Flink Connector Library](external-processors/iggy-connector-flink/iggy-connector-library/README.md).

## Building from Source

This project uses the Gradle Wrapper. Due to Apache Software Foundation policy, the `gradle-wrapper.jar` binary is not checked into the repository. Instead, the `gradlew` script automatically downloads it on first run.

```bash
# Build the project
./gradlew build

# Run tests
./gradlew test
```

The wrapper script will:

1. Download `gradle-wrapper.jar` from the official Gradle repository if missing
2. Verify the SHA256 checksum for security
3. Execute the requested Gradle command

No manual Gradle installation is required.

**Note:** Only the Unix shell wrapper (`gradlew`) is provided. On Windows, use WSL or Git Bash, or install Gradle manually.

## Contributing

Before opening a pull request:

1. **Format code:** `./gradlew spotlessApply`
2. **Validate build:** `./gradlew check`
3. **Use AssertJ for assertions:** Write test assertions with [AssertJ](https://assertj.github.io/doc/) (`assertThat(...)`) instead of JUnit assertions.

These steps keep the code style compliant and make sure that all tests and checkstyle validations pass.
