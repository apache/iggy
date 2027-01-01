# iggy-php

[apache/iggy-php-sdk](https://github.com/apache/iggy-php-sdk) is a mirror of
[apache/iggy/foreign/php](https://github.com/apache/iggy/tree/master/foreign/php).
Open issues and pull requests in [apache/iggy](https://github.com/apache/iggy).

PHP extension bindings for [Apache Iggy](https://iggy.apache.org/), built in Rust with
[`ext-php-rs`](https://github.com/davidcole1340/ext-php-rs).

This repository is experimental. The Rust Iggy SDK is async and Tokio-based, but
this extension exposes `Iggy\Client` as a blocking synchronous PHP API. Each call
drives the lazy global Tokio runtime and blocks the calling PHP thread until the
future resolves; it does not provide fiber-aware or non-blocking I/O.

## Development requirements

- Rust and Cargo
- PHP 8.3 or newer with `php-config` (non-thread-safe builds only, no ZTS)
- `cargo-php` for manual installation and stub generation
- Composer, for installing PHPUnit
- Docker, for running the integration test server

On macOS with Homebrew PHP:

```sh
export PATH="/opt/homebrew/opt/php/bin:$PATH"
export PHP=/opt/homebrew/opt/php/bin/php
export PHP_CONFIG=/opt/homebrew/opt/php/bin/php-config
```

## Install with PIE

On Linux and macOS, [PIE](https://github.com/php/pie) builds this extension from source.
Install Git, Rust, Cargo, Clang with libclang, the PHP development tools (including
`phpize` and `php-config`), Autoconf and Make. Use a non-thread-safe PHP build.
The mirror pins the Rust dependencies to the Iggy commit that supplied the SDK.

Once `apache/iggy-php` is registered on Packagist, use `pie install apache/iggy-php`
for a stable release or `pie install apache/iggy-php:dev-main` for development.
To use the mirror directly before registration, add it to PIE first.

```sh
pie repository:add vcs https://github.com/apache/iggy-php-sdk.git
pie install apache/iggy-php:dev-main
```

## Build with Cargo

```sh
cargo build --release
```

Generate IDE stubs after changing the exported PHP API:

```sh
cargo build
cargo php stubs target/debug/libiggy_php.so -o /tmp/iggy-php.stubs.php
```

Stub generation requires a debug build and cargo-php 0.2.1, the version CI installs. Older
cargo-php releases cannot load the extension. On macOS, use `libiggy_php.dylib`.
The checked-in `iggy-php.stubs.php` is the generated file with the Apache license header
in place of its first line and the `= null` default removed from every `public readonly
?string` property, which PHP refuses on readonly properties. The CI lint job
(`.github/actions/php/pre-merge/action.yml`) applies the same post-processing and fails
if the checked-in stubs drift from the Rust signatures, so copy its commands when
regenerating locally.

## Install with Cargo

```sh
cargo php install --release --yes
```

If the extension is already enabled, reinstall it with:

```sh
cargo php remove --yes
cargo php install --release --yes
```

Verify PHP can load it. If you used an earlier build, update runtime checks from
`iggy-php` to `iggy_php`. The Composer package name stays `apache/iggy-php`.

```sh
php -r 'var_dump(extension_loaded("iggy_php"));'
```

## Releasing

The [mirror workflow](https://github.com/apache/iggy-php-sdk/actions/workflows/mirror.yml)
checks `apache/iggy` every 15 minutes. Its `main` branch supplies `dev-main`.

Register the mirror once on Packagist. The submitting account must maintain
[an existing `apache/*` package](https://packagist.org/packages/apache/).

1. Sign in with GitHub and [submit](https://packagist.org/packages/submit)
   `https://github.com/apache/iggy-php-sdk`. Confirm the name is `apache/iggy-php`.
2. Check [your package list](https://packagist.org/profile/) for an auto-update warning.
   If one appears, follow the [GitHub hook instructions](https://packagist.org/about#how-to-update-packages).

The mirror workflow needs no Packagist credentials.

Use `scripts/bump-version.sh sdk-php --strip-edge` in `apache/iggy` to prepare a stable
version for a vote. After PMC approval and publication of the signed source release,
run the Publish workflow on the approved commit with `publish_other=php`.
Check the dry run first, then set `dry_run=false` and `skip_tag_creation=false`.
The mirror turns `php-sdk-X.Y.Z` into `vX.Y.Z` at that commit's SDK snapshot.
Keep published tags in place. Release corrections under a new version.
Packagist reads versions from Git, so leave `composer.json` without a version field.

## Run Iggy

Build the server from the same `apache/iggy` checkout as the SDK. For a PIE
installation, check out the `rev` pinned in the mirror's `Cargo.toml` for the
installed version. Run this command from the root of `apache/iggy`.

```sh
cargo run --bin iggy-server -- --with-default-root-credentials
```

The root variables bootstrap a new data directory and leave stored credentials
unchanged. Environment credentials override `--with-default-root-credentials`.

The tests assume:

- host: `127.0.0.1`
- port: `8090`
- username: `iggy`
- password: `iggy`

Override them with `IGGY_TCP_ADDRESS`, `IGGY_ROOT_USERNAME`, and `IGGY_ROOT_PASSWORD`.

## Usage

```php
<?php

$client = new \Iggy\Client('127.0.0.1:8090');
$client->connect();
$client->loginUser('iggy', 'iggy');

$stream = 'php-stream';
$topic = 'php-topic';
$partitionId = 0;
$consumerId = 1;

$client->createStream($stream);
$client->createTopic($stream, $topic, 1, null, null, null, null);

$client->sendMessages($stream, $topic, $partitionId, [
    new \Iggy\SendMessage('hello from PHP 1'),
    new \Iggy\SendMessage('hello from PHP 2'),
]);

$polled = $client->pollMessages(
    $stream,
    $topic,
    $partitionId,
    $consumerId,
    \Iggy\PollingStrategy::first(),
    new \Iggy\PollOptions(count: 10),
);

foreach ($polled->messages as $message) {
    echo $message->payload(), PHP_EOL;
}

$next = $client->pollMessages($stream, $topic, $partitionId, $consumerId, $polled->continuation());
```

Consumer group callbacks require a finite message limit. The member reads the
partitions that the server assigns to it. After the example above, each loop
below consumes one of its two messages:

```php
<?php

$consumer = $client->consumerGroup(
    'php-consumer',
    $stream,
    $topic,
    \Iggy\PollingStrategy::next(),
);

$consumer->consumeMessages(
    function (\Iggy\ReceiveMessage $message) use ($consumer): void {
        echo $message->payload(), PHP_EOL;
        $consumer->commit($message->checkpoint());
    },
    1,
);

foreach ($consumer->iterMessages() as $message) {
    echo $message->payload(), PHP_EOL;
    $consumer->commit($message->checkpoint());

    break;
}

$consumer->shutdown();
```

A reader returns whole batches of one partition, and it reads ahead in the
background:

```php
<?php

$reader = $client->reader($stream, $topic, 'php-reader', [$partitionId], \Iggy\PollingStrategy::first());

try {
    $batch = $reader->next();
    foreach ($batch->messages as $message) {
        echo $message->payload(), PHP_EOL;
    }
    $reader->commit($batch->checkpoint());
} finally {
    $reader->close();
}
```

## Message Headers and Ids

A message can carry user headers and an id. A header is a key and a value, and each of them has a kind, which names the type of its bytes. Without a kind, a key or a value gets the kind of its PHP type: `string`, `int64`, `float64` or `bool`.

```php
<?php

use Iggy\PollingStrategy;
use Iggy\PollOptions;
use Iggy\SendMessage;
use Iggy\UserHeader;

$headers = [
    new UserHeader('content-type', 'application/json'),
    new UserHeader('attempt', 3, value_kind: 'uint8'),
];
$client->sendMessages($stream, $topic, $partitionId, [new SendMessage('{"total":12}', $headers, id: 42)]);

$last = $client->pollMessages($stream, $topic, $partitionId, $consumerId, PollingStrategy::last(), new PollOptions(count: 1));
$message = $last->messages[0];
$values = array_column($message->userHeaders(), 'value', 'key');
echo $message->id(), ' ', $values['content-type'], ' ', $values['attempt'], PHP_EOL;
```

- The kinds are `raw`, `string`, `bool`, `int8` to `int128`, `uint8` to `uint128`, `float32` and `float64`. `raw` and `string` take a string of 1 to 255 bytes. The other kinds take a PHP bool, int or float in their range. `uint64`, `int128` and `uint128` also take a decimal string.
- `key` and `value` have the PHP type of their kind, and `key_kind` and `value_kind` name the kinds. An integer above `PHP_INT_MAX` and every 128-bit integer is a decimal string.
- The headers are a list because keys of different kinds can hold the same bytes. A message refuses two headers with the same key and key kind. `userHeaders()` returns the headers in the order of their keys.
- An id is an unsigned 128-bit number, as an int or a decimal string. Without an id, or with 0, a message gets a random id.
- `originTimestamp()` is when the producer created the message, in microseconds. `timestamp()` is when the server stored it. The HTTP request carries no origin timestamp, so for a message sent over HTTP `originTimestamp()` is when the server parsed the request.

## Users

`createUser()`, `getUser()`, `updateUser()` and `deleteUser()` manage users. The [security page](https://github.com/apache/iggy/blob/master/docs/server/security.mdx) lists the permissions that they need and grant.

```php
$stream = $client->createStream('invoices');
$topic = $client->createTopic($stream->id, 'issued', 3);

$client->createUser('billing', 'billing-password', permissions: [
    'streams' => [$stream->id => ['topics' => [$topic->id => ['poll_messages' => true]]]],
]);
print_r($client->getUser('billing')->permissions);

$client->updateUser('billing', status: 'inactive');
$client->deleteUser('billing');
```

- `permissions` is a nested array. `global` holds flags, `streams` holds an array for each stream id, and the `topics` of a stream hold an array for each topic id. A flag that you leave out is false. An unknown name, or a flag that is not a bool, throws before anything is sent.
- `getUser()` returns the same arrays with every flag, so you can pass them to `createUser()`. Its `permissions` are null for a user without permissions.
- The status is `active` or `inactive`. An inactive user cannot sign in, and its sessions end.
- `loginUser()` returns an `Iggy\IdentityInfo` with the `user_id` of the user. `logoutUser()` signs out and keeps the connection.
- Password changes, permission updates and personal access tokens have no typed method.

## Tests

Run these commands from `foreign/php` in an `apache/iggy` checkout. Docker builds
the server from `core/server` and PHPUnit reads fixtures from `core/common` and
`examples/php`.

Run the Dockerized integration suite:

```sh
docker compose -f docker-compose.test.yml up --build --abort-on-container-exit --exit-code-from php-tests
```

Run the PHP test suite:

```sh
composer install
composer test
```

Run Rust verification with a matching PHP embedding library (`libphp`) available
to the linker and dynamic loader:

```sh
cargo test --features ext-php-rs/embed
```

TLS tests are opt-in because they require a TLS-enabled Iggy server and certificate
setup. Set `IGGY_TLS_CONNECTION_STRING` to enable TLS connection tests. Set
`IGGY_TLS_PLAINTEXT_ADDRESS` to run the negative plaintext-to-TLS test.

TLS connection strings use the Rust SDK connection-string format, for example:

```text
iggy+tcp://iggy:iggy@127.0.0.1:8090?tls=true&tls_domain=localhost&tls_ca_file=/path/to/ca.pem
```

## Deprecated connection-string keys

`Iggy\Client::fromConnectionString()` uses the Rust SDK connection-string format.
Use the canonical keys in new connection strings. Existing strings can still
use these aliases.

| Transport | Deprecated key | Canonical key |
| --- | --- | --- |
| TCP and WebSocket | `reconnection_retries` | `reconnection_max_retries` |
| QUIC | `reconnection_reestablish_after` | `reestablish_after` |
| QUIC | `validate_certificate` | `tls_validate_certificate` |

When a key or its alias appears more than once, the last occurrence wins.
A malformed value fails even if a later occurrence would override it.

## Resource Options

Streams and topics carry options. A read returns two arrays of option name to value: `options` holds what the creating or updating client set, `derived_options` what the server filled in. A third array, `option_kinds`, holds the kind of each value, such as `uint64`. Integers above `PHP_INT_MAX`, such as the never-expire and unlimited value 18446744073709551615, are decimal strings, and the 64-bit topic arguments take an int or a decimal string.

```php
$client->createStream('orders', base64_encode(random_bytes(32)));
$stream = $client->getStream('orders');
echo $stream->encryption_key_source, ' ', $stream->encryption_key_fingerprint, PHP_EOL;

$client->createTopic('orders', 'events', 1, 'gzip', 3_600_000_000, null, null,
    partition_resize_policy: 'fixed');
$client->updateTopic('orders', 'events', message_expiry_micros: '18446744073709551615',
    reset: [Iggy\TopicOptionKey::MaxTopicSize]);
print_r($client->getTopic('orders', 'events')->options);

foreach ($client->describeOptions(Iggy\OptionsScope::Topic) as $spec) {
    echo $spec->key, $spec->updatable ? ' updatable' : '', $spec->resettable ? ' resettable' : '', PHP_EOL;
}
```

- The stream encryption key is the stream's own data key: 32 random bytes, passed as canonical padded standard base64. Raw bytes or any other text are refused as `Invalid encryption key` (code 70) before anything is sent. The key travels in the create request, so protecting it in transit with TLS is the caller's job. The server stores it wrapped and never returns it.

  The key, the `loginUser()` and `createUser()` passwords and the `fromConnectionString()` string are marked `#[\SensitiveParameter]`, so exception traces hold a `SensitiveParameterValue` in their place. The `raw` arrays of the create and update calls for streams, topics and users are marked as well, because an unknown key may hold a secret.

  Reads report only `encryption_key_source` (`stream`, `server`, or `none` for a plaintext stream), `encryption_key_fingerprint` and `encryption_kek_fingerprint`, comma-separated during a server key rotation. `Iggy\Client::encryptionKeyFingerprint($key)` computes the fingerprint of a key you hold. Without a key, a server with encryption enabled generates one.
- `updateStream()` renames a stream and `updateTopic()` renames a topic or changes `message_expiry_micros`, `max_topic_size`, `local_retention_age_micros` and `local_retention_size`, and turns `tiered_storage` on, never off. Null arguments keep stored values.
- `reset` takes `Iggy\StreamOptionKey` or `Iggy\TopicOptionKey` cases and returns keys to their server defaults. Only the topic's message expiry, size cap, local retention age and local retention size are resettable, every other case is refused with the server's error.
- A geo topic (`topic_type: 'geo'`) can override six server settings of the same name on each node:
  `fresh_upload_interval_micros`, `consumer_offset_upload_interval_micros`, `positions_publish_interval_micros`,
  `tombstone_grace_micros`, `positions_resume_timeout_micros` and `long_term_rewrite_max_interval_micros`.
  `createTopic()` and `updateTopic()` take each as an int or a decimal string of microseconds. 0 is a value of its own,
  for example no wait, and null leaves the server setting in force. An update can change them but cannot reset them.
  A normal topic refuses them as `Invalid option value` (code 4042).
  Topic reads have properties of the same names. If the topic does not set a duration, its property is null.
- Any topic, geo included, can override two `[tiered_storage]` settings of the same name on each node, taken as an int
  or a decimal string of bytes. `read_cache_size` is the memory each node keeps for what the topic's reads fetch from
  the object store, divided between its partitions, and 0 keeps nothing they fetch. `read_ahead` is the most bytes
  readahead fetches in front of a sequential reader of the topic, and 0 turns readahead off. Null leaves the server
  setting in force. An update can change both on any topic but cannot reset them. On a geo topic, these and the six
  durations are the only options an update can change. Topic reads have properties of the same names, null when the
  topic does not set one.
- `raw` on create and update sends string-valued keys this build does not know, and `raw_reset` resets keys by name. The server decides whether each one is accepted. A name listed twice across `reset` and `raw_reset` is refused as `Invalid command`.
- `createTopic()` takes `replication_factor`, how many nodes store each partition: 1 to 32 and at most the cluster's node count. Null lets the server's `[cluster] default_replication_factor` apply. The factor is create-only, and a value out of range is refused as `Invalid replication factor` (code 2018).
- `createStream()` and `createTopic()` return the details of the new stream or topic, with its id. In the `createTopic()` reply, each partition has one empty segment. Its offset, size and message count are zero. A stream read's `topics` holds one `Iggy\Topic` per topic.
- A topic read's `partitions` holds one `Iggy\Partition` per partition with `id`, `created_at`, `segments_count`, `current_offset`, `size_bytes`, `messages_count`, `members` (the node ids that store the partition) and `in_sync_members` (the members its primary last reported in sync and that are up, empty until it first reports).
- `describeOptions(Iggy\OptionsScope)` returns the server catalog as `Iggy\OptionSpec` objects with `key`, `kind`, `updatable`, `resettable`, `secret`, `read_only`, `critical`, `default_value` and `description`.
- SDK exceptions carry the server error code in `getCode()`, for example 4103 (option cannot be updated), 4104 (option cannot be reset), 4105 (read-only option), 4108 (root user cannot be changed by this caller), 4041 (unsupported option key), 4042 (invalid option value) and 2018 (invalid replication factor).
- An empty payload is valid. A poll reply that does not decode throws code 4021 (cannot read message payload) instead of 4025, and no call throws 4024 or 4025.

## List Pages

`getStreamsPage()`, `getTopicsPage()`, `getPartitionsPage()`, `getConsumerGroupsPage()` and `getUsersPage()` read one page of a list. Named arguments set the order, the direction, the limit, the cursor and a name filter. To read the next page, call the method again with the same arguments and the `next` of the page as `cursor`. A page can be empty and still have a `next`, so a walk ends at the first page without one.

```php
use Iggy\PageOrder;

$cursor = null;
do {
    $page = $client->getStreamsPage(order: PageOrder::Created, limit: 50, cursor: $cursor, name: 'orders');
    foreach ($page->items as $stream) {
        echo $stream->id, ' ', $stream->name, PHP_EOL;
    }
    $cursor = $page->next;
} while ($cursor !== null);
```

- A null `order` reads in `PageOrder::Id` order, and `descending: true` reverses the order. `PageOrder::Created` sorts by creation time and then by id. Partitions and consumer groups walk by id in both orders, because their ids follow creation.
- `limit` is 1 to 1000, and a null `limit` reads 100. `name` keeps the entries whose name holds the text, case-sensitive, and is 1 to 255 bytes. A partition has no name, so `getPartitionsPage()` takes no `name`.
- A cursor is the `pg1_` text that the CLI and the HTTP API use. It holds only a position, so send it back with the same order, direction, filter and parent ids.
- A query out of range, or a cursor text that the client cannot read, throws `Invalid command` (code 3) before anything is sent. The server refuses a cursor that does not fit the query, and a partition name, with the same error. Over HTTP, these server refusals throw code 300, and the message holds the server's error.
- The argument check runs first. A `limit` that is not an integer or does not fit 32 unsigned bits throws `IggyException` with code 0.
- `getStreams()` and `getTopics()` read every page and return one array.
- Each page is a separate read. An entity that someone creates or deletes during a walk can appear or not appear, so a walk is not a snapshot. `getMetadataChanges()` gives an exact copy. `getTopicsPage()` of a stream that does not exist returns an empty page without `next`.
- Pages hold `Iggy\Stream`, `Iggy\Topic`, `Iggy\Partition`, `Iggy\ConsumerGroup` or `Iggy\UserInfo` objects with readonly snake_case properties. `created_at` is in microseconds. Streams, topics and users return `options`, `derived_options` and `option_kinds` arrays like `StreamDetails`, and streams also return its three `encryption_*` properties.
- The reply of `getStream()` or `getTopic()` can pass the server cap of a little over 64 MB. Over TCP, QUIC and WebSocket, the call then throws `ReplyTooLarge` (code 97). The connection stays usable, and `getTopicsPage()` and `getPartitionsPage()` read such a stream or topic in pages.

## Metadata Changes

`getMetadataChanges()` reads the node's change log: one record per public result of a committed metadata operation, such as a stream created, a topic renamed, a user's permissions changed or a session closed. A mirror keeps a cursor, asks for the records after it, and stores the returned `next` cursor. The call needs root or the global `manage_servers` permission, and a query the server would refuse throws `Invalid command` (code 3) before anything is sent.

```php
use Iggy\MetadataChangeGroup;
use Iggy\MetadataChangeStart;
use Iggy\MetadataChangeStatus;

function follow(Iggy\Client $client, array $groups): void
{
    $start = MetadataChangeStart::earliest();
    while (true) {
        $page = $client->getMetadataChanges($start, $groups);
        switch ($page->status) {
            case MetadataChangeStatus::Ok:
                foreach ($page->records as $record) {
                    echo $record->op, ' ', $record->kind?->value ?? 'unknown', PHP_EOL;
                }
                if ($page->next !== null) {
                    $start = MetadataChangeStart::after($page->next);
                }
                if (!$page->has_more) {
                    sleep(1);
                }
                break;
            case MetadataChangeStatus::Behind:
                usleep(100_000);
                break;
            default:
                $start = rebuild($client, $groups);
        }
    }
}

// Pages the current state, then returns the position to follow from.
function rebuild(Iggy\Client $client, array $groups): MetadataChangeStart
{
    $start = MetadataChangeStart::current();
    while (true) {
        $page = $client->getMetadataChanges($start, $groups);
        if ($page->status === MetadataChangeStatus::Behind) {
            usleep(100_000);
            continue;
        }
        if ($page->status !== MetadataChangeStatus::Ok) {
            $start = MetadataChangeStart::current();
            continue;
        }
        foreach ($page->items as $item) {
            echo $item->group?->value ?? 'unknown', PHP_EOL;
        }
        if ($page->current_page_token !== null) {
            $start = MetadataChangeStart::current($page->current_page_token);
        } elseif ($page->next !== null) {
            return MetadataChangeStart::after($page->next);
        } else {
            $start = MetadataChangeStart::current();
        }
    }
}

follow($client, [MetadataChangeGroup::Streams, MetadataChangeGroup::Topics]);
```

- `Expired` means the log no longer holds the history after the cursor, and `Reset` means the cursor belongs to another history, for example after the data directory was rebuilt. Either way the mirror rebuilds from current state pages and then follows the changes after the anchor they return.
- Current pages need the parent groups of every selected group, for example `Topics` with `Streams`. Keep a rebuilt state private until a change page answers `Ok` with `has_more` false and a `head_op` at or above the last current page's.
- Pages, cursors, page tokens, records, items and bodies expose their values as readonly snake_case properties, like `StreamDetails`, for example `$record->change->stream_created_op`, so `==` compares their contents. `$record->kind` names the body class in `$record->change`, for example `Iggy\MetadataStreamChange` for `StreamCreated` and `StreamUpdated`.
- A record or item this build does not know has a null `kind` or `group` and a `MetadataUnknownChange` or `MetadataUnknownItem` body with its codes and raw body, so a mirror can stop there rather than skip a change.
- Stream, topic and user bodies return `options`, `derived_options` and `option_kinds` arrays like `StreamDetails`: a stream's key source and fingerprints, never its key.
- Unsigned 64-bit values such as ops and timestamps are ints, or decimal strings above `PHP_INT_MAX`. Log ids, checksums and client ids are 128-bit decimal strings. A cursor cast to string gives its `mc1_` text and a page token its `cs1_` text, and `MetadataChangeCursor::parse()` and `MetadataCurrentPageToken::parse()` read them back, so a mirror can store its position as a string.
- `MetadataChanges::decode()` reads the payload `sendBinaryRequest(17, ...)` returns, and `MetadataChanges::fromJson()` the body of `GET /metadata/changes`.

## API Notes

- `new Iggy\Client($address, new Iggy\PendingOperationsConfig(256, 64 * 1024 * 1024))`
  configures client-wide active/retained mutation limits. Both limits must be positive;
  omission uses 256 operations and 64 MiB of frozen headers and bodies. Admission waits
  within the operation deadline before assigning an ID. Queued writer references keep
  bytes charged after abandonment or reset until their final owner releases the frame.
  TCP, QUIC and WebSocket connection strings accept `max_pending_operations` and
  `max_pending_operation_bytes`, for example
  `iggy+quic://iggy:iggy@localhost:8080?max_pending_operations=256&max_pending_operation_bytes=67108864`.
- `new Iggy\Client($address, client_rack: 'eu-west-1a')` names the rack, or zone, of the
  client, as `client_rack=eu-west-1a` does in a connection string. A partition reader and a
  consumer without a group then read from an in-sync replica in this rack, and balanced sends
  prefer the partitions whose primary is in it. A blank rack throws.
- `Iggy\Exception\PendingOperationException` preserves the read-only `operation_id`
  decimal string and `kind` (`uncertain`, `lane_blocked`, `fetch_progress_uncertain`,
  or `not_retained`).
  Its read-only `partition_id` names the blocked partition of a fetch, or is
  `null` for other pending operations.
  `getCode()` returns the SDK error code. Keep IDs as strings: PHP integers cannot
  represent the full unsigned 64-bit range. `lane_blocked` identifies an earlier
  operation, and the blocked call was not sent. `not_retained` does not prove
  that the earlier operation failed to commit.
- `Iggy\Client::resolveOperation(string $operation_id, ?int $timeout_micros = null)`
  replays that retained operation, with a positive timeout (30 seconds by default).
  A proved committed business rejection raises its original exception and frees the
  lane. An uncertain result keeps the operation retained for another resolution attempt.
  `abandonOperation(string $operation_id)` releases it without proving whether it
  committed. Both methods reject malformed or overflowing IDs. HTTP does not support
  retained-operation recovery. A session reset, disconnect or shutdown discards
  replayable retained mutations. The client keeps the proved outcomes of its last
  `max_pending_operations` replays, also across a session reset. A later
  `resolveOperation()` of a proved operation returns the same outcome without a request.
- Unknown committing fetch progress raises code 14010 with kind `fetch_progress_uncertain`. Its local recovery ID and affected progress blocks survive reconnect and session replacement.

  `resolveOperation()` returns that error without I/O. A definitive late binary reply releases the block. Otherwise `abandonOperation()` releases all affected partitions without stopping the server request. If the reply arrived first, abandonment throws `OperationNotRetained` (14008).

  GetOffset and stateless reads remain available for inspection. Raw partial replies keep wire statuses. A later affected progress call raises code 14009 with the partition and recovery ID. Fetch retention uses a separate bounded pool with the configured operation/byte limits and stores target metadata only.
- Receipt access follows the server's [session and revocation policy](https://github.com/apache/iggy/blob/master/core/server/README.md#sessions-and-retry-receipts).
  An unresolved operation cannot recover its receipt after its original session
  ends, even after a new login or account reactivation. A fresh send can duplicate it.
- Each node counts the messages in its stream, topic and system stats. After a
  successful send, a node that is not the partition primary shows the new count
  only after the next prepare or commit broadcast. When no other write follows,
  this delay is at most `cluster.commit_busy_heartbeat_interval` (500 ms by default).
  See [metadata freshness and counters](https://github.com/apache/iggy/blob/master/core/server/README.md#metadata-freshness-and-counters).
- Over HTTP a stream, topic, consumer group, user or consumer travels as text in the URL, and the
  server reads text that is a number, such as `"7"` or `"007"`, as the id 7. So an HTTP client refuses a
  name that is a number before it sends anything. Pass the id of such a resource instead.
- Methods are exposed to PHP as camelCase, for example `createStream()` and
  `pollMessages()`.
- Classes live in the `Iggy` namespace, for example `Iggy\Client` and
  `Iggy\SendMessage`.
- Partition IDs use the Iggy partition index. For a topic with one partition, use `0`.
- Passing `null` as the partition to `storeOffset()` or `deleteOffset()` uses the
  current consumer partition, and is rejected until at least one message has been
  polled. Pass an explicit partition id before the first poll.
- `consumeMessages()` requires an explicit finite limit. It does not run forever
  by default. An exception of the callback ends the run, and `consumeMessages()`
  throws it. In the callback, `commit()`, `storeOffset()`, `deleteOffset()` and the
  getters work. `seek()`, `shutdown()`, `iterMessages()` and `consumeMessages()` throw
  there.
- Use `iterMessages()` with `foreach` or `LimitIterator`. For both ordinary and geo consumers, `valid()` waits for a message without marking it delivered. After `valid()` returns true, `next()` skips the message if you omit `current()`. Neither `next()` nor `rewind()` reads ahead. A new `foreach` resumes after the last message the iterator returned.
- `current()` takes a message from the shared stream. Repeated calls return the same item. A seek, rebalance or another iterator can change the next message after `valid()` returns true. In that case `current()` waits for a message at the new position and can return `null` on idle timeout or shutdown.
- Iterators on one consumer share a stream. With automatic commits, `CommitAfter::Delivery` counts the message at `current()`. With `CommitAfter::Processing`, advancing the iterator, taking the next message through another iterator or calling `shutdown()` counts the previous message. A nested `consumeMessages()` counts its own successful callbacks. Committing a later message in the same partition also covers earlier messages, so finish the outer message first.
- `pollMessages()` returns an `Iggy\PolledMessages` batch with `partition_id`,
  `current_offset`, `count` and `messages`. `Iggy\PollOptions` sets `count`,
  `max_wait_micros`, `min_count`, `max_bytes` and `commit`, and refuses
  invalid limits before anything is sent.
- `commit` takes an `Iggy\CommitPolicy`: `CommitPolicy::manual()`, the default, stores
  nothing, `CommitPolicy::onRead()` makes the server store the offset of each reply, and
  `CommitPolicy::auto(new AutoCommit(...))` makes a reader or a consumer store the latest
  counted position every `interval_micros` or on a `CommitEvery` event, and on close or
  shutdown. A message counts as its `CommitAfter` says: after processing (the default),
  at delivery, or when `mark($checkpoint)` marks it. `AutoCommit::default()` stores every
  10,000 messages or 5 seconds after processing. `pollMessages()` refuses `auto()`.
- With `CommitPolicy::onRead()`, the server stores the offset of each reply. A lost reply, including a disconnect while the poll waits, throws `FetchProgressUncertain` (14010). Progress on that partition stays blocked until a definitive late binary reply or `abandonOperation()` releases it. After `disconnect()`, call `connect()` and `loginUser()` to sign in again.
- `createConsumerGroup()`, `getConsumerGroup()` and `deleteConsumerGroup()` manage the
  consumer groups of a topic. `getConsumerGroup()` lists the members with their partitions.
- `consumerGroup()` builds a member of a consumer group, and creates a missing group
  by default. `reader()` builds a batch reader of chosen partitions as a standalone
  consumer, and `groupReader()` a batch reader of an existing consumer group. A group
  create or join with an unknown outcome throws its error, and the next `groupReader()`
  or `consumerGroup()` joins again. A join that landed keeps its member in the group
  until the session ends.
- `geoConsumerGroup()` reads a [geo topic](../../core/server/docs/GEO_TOPICS.md#consumers) and its
  shadow topics as one consumer. Each topic has its own group of the same name, with its own
  offsets. `iterMessages()` yields `Iggy\GeoReceivedMessage` objects with a `message` and an
  `origin`, and an error of one topic throws `Iggy\Exception\GeoReadException` with its `origin`
  and its `stream`.
- `PartitionReader::next()` waits until a batch arrives. Give `timeout_micros` to
  limit the wait. At the timeout, `next()` returns `null`, and the script gets control
  back. A batch that arrives later stays in the reader for the next call.
- `startPollMessages()` returns a `PendingPoll`. Its `wait($timeout_micros)` returns a batch or `null` while the poll runs. A binary connection can carry other requests, including sends, while a poll waits. Calls that move the same partition's offset can wait behind a committing poll.
- `cancel()` keeps an already completed batch or error for one `wait()`. On binary transports a parked `CommitPolicy::onRead()` poll that accepts cancellation stores nothing. In that case `wait()` throws `the poll already ended`. If the server can still commit, `cancel()` waits up to two seconds for the reply. Call `wait()` to collect the result even if the reply arrives later. The original request deadline still applies. Destroying the poll discards any result you did not collect.
- HTTP cancellation stops the local wait. The server can still store the offset. If an unresolved committing poll blocks progress, check the stored offset and use `abandonOperation()` with the operation ID before you resume.
- The default options of a reader or a consumer wait 5 seconds for up to 1000
  messages. A wait of 0 polls an idle topic in a busy loop. `prefetch_bytes`
  (16 MiB) and `prefetch_messages` (16000) are the requested budgets for the
  requests in flight and the queued batches. Each effective budget holds at
  least 32 full batches: 32 MiB and 32000 messages with the default options.
- With `CommitPolicy::manual()`, the consumer stores no offset. Commit checkpoints
  after processing, or each restart reads the same messages again.
- With `CommitPolicy::auto()`, `consumeMessages()` counts a message before calling the callback under `CommitAfter::Delivery` and after it returns under `CommitAfter::Processing`. A callback exception ends the run. Under `CommitAfter::Processing` the message stays uncounted, but the same consumer can commit past it. To replay it, seek to its offset or start a new consumer with `Next` in the same group before any later commit.
- Every received message has a `checkpoint()`: the position after the message, with
  the partition incarnation, which changes when the partition is deleted and recreated,
  and the consumer group owner generation. Commit it with `Iggy\Consumer::commit()` or
  `Iggy\PartitionReader::commit()`, on the consumer or the reader that delivered it. A
  commit after a recreation is refused instead of landing on the newer partition. After
  an owner change, the consumer or reader checks whether the partition history and
  stored offset still match its known and possible progress and retries under the new
  owner if they do; otherwise it refuses the commit and ends the assignment.
  `storeOffset()` commits under the context of the latest message consumed from that
  partition. `PolledMessages::checkpoint()` covers the whole batch.
- PHP cannot cancel `commit()` and `seek()` of a reader or a consumer, or `storeOffset()`
  and `deleteOffset()` of a consumer, so each one ends at a deadline 10 s after its start.
- When `commit()`, `seek()`, `PartitionReader::close()` or `Consumer::shutdown()` abandons an
  offset write with an unknown outcome, it throws `TransientNotCommitted` (57) without an
  operation ID, and a later write of the partition can go out. The offset calls of
  `Iggy\Client` still throw `PendingOperationException` with kind `uncertain`.
- `PolledMessages::continuation()` continues a poll after the batch, under the
  partition context of the batch. A read after a recreation fails with
  `HistoryUnavailable` (87). A continuation cannot move to another process: store a
  checkpoint there, and start the other process with `PollingStrategy::next()`.
- `Client::deleteConsumerPosition()` deletes the offset stored for the partition of a
  checkpoint, under the partition history that delivered it.
- A failed read of a reader or of `iterMessages()` throws `Iggy\Exception\ReadException`.
  `consumeMessages()` throws it only for an error that ends its run, such as
  `HistoryUnavailable` (87), and the consumer retries the other failed reads.
  `getCode()` is the error code, `getPrevious()` the typed exception that a direct call
  would throw, `partition_id` the partition or `null`, and `skip` the continuation after
  a message that does not decode. The reader retries by itself. `HistoryUnavailable`
  (87) stops the partition until `seek()`.
- After a lost poll, `FetchProgressUncertain` (14010) can report the inclusive skipped range in `lost` as `[first, last]`. The gap can include offsets lost to retention or a refusal and offsets another member processed. If `revoked` is also true, the lost poll committed the range before a rebalance moved the partition and no member delivers it automatically. Read again without abandoning or seeking to receive any retained batch and then any error that stopped the partition.
- If `revoked` is true, the unresolved read belongs to an assignment that ended.
  Resume consumption without abandoning or seeking. `first_missing` gives the first
  potentially missing offset when known. For a stopped partition with `first_missing`,
  after any needed `abandonOperation()`, call
  `seek($partitionId, PollingStrategy::offset($firstMissing))` to read the range again
  or `seek($partitionId, PollingStrategy::next())` to skip it. For a blocked partition
  (`PartitionLaneBlocked`), the operation ID can name an offset store or delete rather
  than a committing read, and `abandonOperation()` discards an unresolved write without
  proving its outcome. Call `resolveOperation()` first to prove an offset write and
  release the block (for a committing read it throws `FetchProgressUncertain` without
  I/O; over HTTP it throws `FeatureUnavailable`). Call `abandonOperation()` only for a
  committing read or when you accept dropping an unresolved write, and then call
  `seek()`. If a late binary reply or resolution released the block first, abandonment
  throws `PendingOperationException` with kind `not_retained`. Still call `seek()`.
- `PartitionReader::close()` waits for started seek writes and in-flight committing reads to settle. Final owner checks, offset writes and group leave then share ten seconds.
- `Consumer::shutdown()` starts its ten-second budget at the call. Draining queued offsets, settling seek writes and waiting for committing reads all use time from that budget.
- Both calls reserve the last quarter of the budget for leaving a consumer group. With `CommitPolicy::onRead()`, different partitions can rewind concurrently to their last delivered positions so the next run can read the remaining messages.
- When the last `Consumer` or iterator reference disappears without `shutdown()`, cleanup tries for two seconds to flush counted automatic offsets and leave the group. It skips unfinished work and does not rewind `onRead()` prefetches. A failed leave can keep the member in its group until the session expires. Destroying a reader without `close()` or losing the process can also skip prefetched `onRead()` messages up to the effective budget, which holds at least 32 batches.
- A poll with a fresh strategy, or an offset write without a checkpoint, uses the
  context of its route. It can fail once with `HistoryUnavailable` (87), or
  `ConsumerGroupPartitionNotOwned` (5009) for a consumer group, after another client
  deleted and recreated the partition. The failed route is dropped, and the next call
  routes again. Both errors surface as `Iggy\Exception\IggyException`.
- `Iggy\PollingStrategy::timestamp()` and `Iggy\PollingStrategy::timestampMicros()`
  expect microseconds since the Unix epoch. Use
  `Iggy\PollingStrategy::timestampSeconds()` for PHP `time()` values.
- PHP strings are passed as named identifiers, including strings that contain
  only digits. PHP integers are passed as numeric identifiers.
- `getConnectionInfo()` returns the `protocol` of the client and the `server_address` that
  it talks to. A client that connects to a follower moves to the metadata leader, and the
  address then names the leader. `getClusterMetadata()` returns the `name` of the cluster
  and its `nodes`, each with a `replica_id`, a `name`, an `ip`, the ports of its
  `endpoints`, a `role` and a `status`.
- `getClusterIdentity()` returns the `name` of the cluster, its `geo_origin` and its
  `cluster_uid` as 32 lowercase hex characters. `geo_origin` is null when the node sets no
  `[geo] origin`, and `cluster_uid` is null until the first metadata operation of the
  cluster committed.
- `Iggy\SendMessage::payload` and `Iggy\ReceiveMessage::payload()` copy the payload
  bytes into a PHP string on each read. Cache large payloads in PHP if they will
  be read repeatedly.
- Message IDs and checksums are returned as decimal strings. Offset and timestamp
  getters return PHP integers and are limited to `PHP_INT_MAX`.
- `Iggy\Client::sendBinaryRequest(int $code, string $payload): string` sends a
  command code and payload and returns the raw response body.
- `Iggy\Client::sendBinaryRequestToReplica(int $code, string $payload, int $replica_id): string` sends a raw command to one node of a cluster, named by the `replica_id` that `getClusterMetadata()` returns, for example to read that node's `GetStats`. Replicated commands, polls, consumer-offset reads and session-control codes throw an invalid-command exception before anything is sent. An unknown id throws an invalid-identifier exception, and a `NotPrimary` reply is thrown, never sent to another node.
- `Iggy\Client` is synchronous and blocks the current PHP thread.
- The extension owns a lazy global Tokio runtime. Do not call `pcntl_fork()` after
  the first Iggy SDK call; the child process inherits file descriptors but not
  Tokio worker threads. Runtime initialization failure is unrecoverable and aborts
  extension use.
