<?php
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

declare(strict_types=1);

// The argument forms of conformance/README.md as SDK values. An identifier needs no conversion:
// the SDK takes an int as an id and a string as a name, as the arguments carry them.

namespace Iggy\Conformance;

use Iggy\AutoCommit;
use Iggy\Checkpoint;
use Iggy\CommitAfter;
use Iggy\CommitEvery;
use Iggy\CommitPolicy;
use Iggy\MetadataChangeCursor;
use Iggy\MetadataChangeStart;
use Iggy\MetadataCurrentPageToken;
use Iggy\PolledMessages;
use Iggy\PollingStrategy;
use Iggy\SendMessage;
use Iggy\UserHeader;

/** The u64 maximum, which the SDK reads as never expire and as unlimited. */
const U64_MAX = '18446744073709551615';

const MICROS_PER_MILLISECOND = 1_000;

/** The default consumer of the Rust SDK, which the contract refers to. The PHP SDK has none. */
const DEFAULT_CONSUMER = ['consumer' => 0];

/**
 * The partitions of a topic that a create leaves out, DEFAULT_PARTITIONS_COUNT of the Rust SDK. The
 * PHP SDK has no default.
 */
const DEFAULT_PARTITIONS_COUNT = 1;

/** A keyword such as "first", or a one-key object such as {"offset": "3"}, as its key and value. */
function keyed(array|string $value): array
{
    if (is_string($value)) {
        return [$value, null];
    }

    return count($value) === 1
        ? [array_key_first($value), reset($value)]
        : throw new Failure('expected a keyword or a one-key object: ' . json($value));
}

/**
 * The id or the name of a consumer, and whether it is a consumer group.
 *
 * @return array{int|string, bool}
 */
function consumer_identity(array $value): array
{
    [$kind, $id] = keyed($value);

    return match ($kind) {
        'consumer' => [$id, false],
        'group' => [$id, true],
        default => throw new Failure("unknown consumer kind {$kind}"),
    };
}

/**
 * The checkpoint of a message by its index in the last poll of the client. The SDK makes a
 * checkpoint only for a message that it polled.
 */
function checkpoint(?PolledMessages $lastPoll, int $message): Checkpoint
{
    if ($lastPoll === null) {
        throw new Failure('the client has no poll_messages answer to take a checkpoint from');
    }

    return $lastPoll->checkpointAt($message)
        ?? throw new Failure("the last poll_messages answer of the client has no message {$message}");
}

function strategy(array|string $value): PollingStrategy
{
    [$kind, $argument] = keyed($value);

    return match ($kind) {
        'first' => PollingStrategy::first(),
        'last' => PollingStrategy::last(),
        'next' => PollingStrategy::next(),
        'offset' => PollingStrategy::offset(u64_as_int($argument, 'offset')),
        'timestamp' => PollingStrategy::timestamp(u64_as_int($argument, 'timestamp')),
        default => throw new Failure("unknown strategy {$kind}"),
    };
}

function commit_policy(string $commit): CommitPolicy
{
    return match ($commit) {
        'manual' => CommitPolicy::manual(),
        'on_read' => CommitPolicy::onRead(),
        // Each message once the caller takes the next one, and the last one on close, with no
        // timer.
        'after_processing' => CommitPolicy::auto(
            new AutoCommit(every: CommitEvery::message(), after: CommitAfter::Processing),
        ),
        default => throw new Failure("unknown commit policy {$commit}"),
    };
}

/** The partition of a send. The SDK sends only to a partition that the caller names. */
function partition_id(array|string $partitioning): int
{
    [$kind, $value] = keyed($partitioning);

    return $kind === 'partition_id'
        ? $value
        : throw new Unsupported("the SDK sends to a partition id, not with {$kind} partitioning");
}

function send_message(
    ?string $id = null,
    ?string $payload = null,
    ?string $payload_hex = null,
    array $headers = [],
): SendMessage {
    if (($payload === null) === ($payload_hex === null)) {
        throw new Failure('a message needs exactly one of payload and payload_hex');
    }
    $headers = array_map(static fn (array $header): UserHeader => new UserHeader(
        header_value(...$header['key']),
        header_value(...$header['value']),
        $header['key']['kind'],
        $header['value']['kind'],
    ), $headers);

    return new SendMessage($payload ?? hex_bytes($payload_hex), $headers, $id);
}

/** The PHP value of a header key or a header value from its kind and its reversible text. */
function header_value(string $kind, string $value): bool|int|float|string
{
    return match ($kind) {
        'raw' => base64_decode($value, true),
        'bool' => $value === 'true',
        'float32' => unpack('G', hex_bytes(substr($value, 2)))[1],
        'float64' => unpack('E', hex_bytes(substr($value, 2)))[1],
        'string', 'uint64', 'int128', 'uint128' => $value,
        default => (int) $value,
    };
}

/**
 * The message expiry or the size cap of a new topic as decimal text, which the SDK also takes
 * above PHP_INT_MAX. Null leaves it to the server default.
 */
function topic_limit(?string $value, string $forever): ?string
{
    return match ($value) {
        null, 'server_default' => null,
        $forever => U64_MAX,
        default => u64($value, 'a topic limit'),
    };
}

/** The message expiry or the size cap of a topic update, which null leaves as it is. */
function updated_topic_limit(?string $value, string $forever): ?string
{
    return $value === 'server_default'
        ? throw new Unsupported('the SDK returns a topic limit to the server default with reset only')
        : topic_limit($value, $forever);
}

function metadata_start(array|string $value): MetadataChangeStart
{
    [$kind, $argument] = keyed($value);

    return match ($kind) {
        'earliest' => MetadataChangeStart::earliest(),
        'latest' => MetadataChangeStart::latest(),
        'after' => MetadataChangeStart::after(MetadataChangeCursor::parse($argument)),
        'current' => MetadataChangeStart::current(
            $argument === null ? null : MetadataCurrentPageToken::parse($argument),
        ),
        default => throw new Failure("unknown metadata start {$kind}"),
    };
}

/** A u64 of milliseconds as the microseconds that the SDK takes. */
function micros(string $milliseconds, string $name): int
{
    $milliseconds = u64_as_int($milliseconds, $name);

    return $milliseconds <= intdiv(PHP_INT_MAX, MICROS_PER_MILLISECOND)
        ? $milliseconds * MICROS_PER_MILLISECOND
        : throw new Unsupported("the SDK takes {$name} as an int of microseconds, and this one does not fit");
}

/** A u64 argument for a parameter of the SDK that takes an int, which stops at PHP_INT_MAX. */
function u64_as_int(string $text, string $name): int
{
    return is_at_most(u64($text, $name), (string) PHP_INT_MAX)
        ? (int) $text
        : throw new Unsupported("the SDK takes {$name} as an int, which stops at " . PHP_INT_MAX);
}

/** A u64 argument, which is decimal text without a sign, padding or leading zeros. */
function u64(string $text, string $name): string
{
    return preg_match('/\A(?:0|[1-9][0-9]*)\z/', $text) === 1 && is_at_most($text, U64_MAX)
        ? $text
        : throw new Failure("{$name} is not decimal text of a u64: " . json($text));
}

/** Compares two numbers in decimal text, because PHP compares long ones as floats. */
function is_at_most(string $number, string $limit): bool
{
    return strlen($number) < strlen($limit)
        || (strlen($number) === strlen($limit) && strcmp($number, $limit) <= 0);
}

function hex_bytes(string $text): string
{
    return preg_match('/\A(?:[0-9a-fA-F]{2})*\z/', $text) === 1
        ? hex2bin($text)
        : throw new Failure('invalid hex: ' . json($text));
}
