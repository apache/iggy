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

// The canonical result forms of core/conformance/src/canonical.rs. The orchestrator decodes each
// result into its form and refuses a missing or unknown field.

namespace Iggy\Conformance;

use Iggy\ClusterMetadata;
use Iggy\ClusterNode;
use Iggy\ConsumerGroupDetails;
use Iggy\ConsumerGroupMember;
use Iggy\OptionSpec;
use Iggy\Partition;
use Iggy\PolledMessages;
use Iggy\ReceiveMessage;
use Iggy\Stream;
use Iggy\StreamDetails;
use Iggy\Topic;
use Iggy\TopicDetails;
use Iggy\UserHeader;
use Iggy\UserInfoDetails;

function stream(Stream|StreamDetails $stream): array
{
    return [
        'id' => $stream->id,
        'name' => $stream->name,
        'created_at' => (string) $stream->created_at,
        'size_bytes' => (string) $stream->size_bytes,
        'messages_count' => (string) $stream->messages_count,
        'topics_count' => $stream->topics_count,
        'options' => options($stream),
    ];
}

function stream_details(StreamDetails $stream): array
{
    return stream($stream) + ['topics' => array_map(topic(...), $stream->topics)];
}

function topic(Topic|TopicDetails $topic): array
{
    return [
        'id' => $topic->id,
        'name' => $topic->name,
        'created_at' => (string) $topic->created_at,
        'size_bytes' => (string) $topic->size_bytes,
        'messages_count' => (string) $topic->messages_count,
        'partitions_count' => $topic->partitions_count,
        'options' => options($topic),
    ];
}

function topic_details(TopicDetails $topic): array
{
    return topic($topic) + ['partitions' => array_map(partition(...), $topic->partitions)];
}

function partition(Partition $partition): array
{
    return [
        'id' => $partition->id,
        'created_at' => (string) $partition->created_at,
        'segments_count' => $partition->segments_count,
        'current_offset' => (string) $partition->current_offset,
        'size_bytes' => (string) $partition->size_bytes,
        'messages_count' => (string) $partition->messages_count,
    ];
}

function polled_messages(PolledMessages $polled): array
{
    return [
        'partition_id' => $polled->partition_id,
        'current_offset' => (string) $polled->current_offset,
        'count' => $polled->count,
        'messages' => array_map(message(...), $polled->messages),
    ];
}

function received_message(ReceiveMessage $message): array
{
    return ['partition_id' => $message->partitionId(), 'message' => message($message)];
}

function message(ReceiveMessage $message): array
{
    $payload = $message->payload();
    $view = [
        'offset' => (string) $message->offset(),
        'id' => $message->id(),
        'timestamp' => (string) $message->timestamp(),
        'origin_timestamp' => (string) $message->originTimestamp(),
        'checksum' => $message->checksum(),
        'payload_hex' => bin2hex($payload),
        'headers' => array_map(user_header(...), $message->userHeaders()),
    ];

    return is_utf8($payload) ? $view + ['payload' => $payload] : $view;
}

function user_header(UserHeader $header): array
{
    return [
        'key' => ['kind' => $header->key_kind, 'value' => value_text($header->key_kind, $header->key)],
        'value' => ['kind' => $header->value_kind, 'value' => value_text($header->value_kind, $header->value)],
    ];
}

function consumer_group(ConsumerGroupDetails $group): array
{
    return [
        'id' => $group->id,
        'name' => $group->name,
        'partitions_count' => $group->partitions_count,
        'members_count' => $group->members_count,
        'members' => array_map(static fn (ConsumerGroupMember $member): array => [
            'id' => $member->id,
            'partitions_count' => $member->partitions_count,
            'partitions' => $member->partitions,
        ], $group->members),
    ];
}

/** The form has the global permissions only. */
function user_details(UserInfoDetails $user): array
{
    return [
        'id' => $user->id,
        'username' => $user->username,
        'status' => $user->status,
        'created_at' => (string) $user->created_at,
        'permissions' => $user->permissions === null ? null : ['global' => $user->permissions['global']],
        'options' => options($user),
    ];
}

function cluster_metadata(ClusterMetadata $cluster): array
{
    return [
        'name' => $cluster->name,
        'nodes' => array_map(static fn (ClusterNode $node): array => [
            'replica_id' => $node->replica_id,
            'name' => $node->name,
            'ip' => $node->ip,
            'endpoints' => [
                'tcp' => $node->endpoints->tcp,
                'quic' => $node->endpoints->quic,
                'http' => $node->endpoints->http,
                'websocket' => $node->endpoints->websocket,
            ],
            'role' => $node->role,
            'status' => $node->status,
        ], $cluster->nodes),
    ];
}

function raw_reply(string $payload): array
{
    return ['payload_hex' => bin2hex($payload)];
}

function option_spec(OptionSpec $spec): array
{
    return [
        'key' => $spec->key,
        'kind' => $spec->kind,
        'updatable' => $spec->updatable,
        'resettable' => $spec->resettable,
        'secret' => $spec->secret,
        'read_only' => $spec->read_only,
        'critical' => $spec->critical,
    ];
}

/** The options that a client set and those that the server derived, as one map. */
function options(object $resource): \stdClass
{
    $kinds = $resource->option_kinds;
    $entries = [];
    foreach ([[$resource->derived_options, false], [$resource->options, true]] as [$options, $isExplicit]) {
        foreach ($options as $key => $value) {
            $entries[$key] = [
                'value' => value_text($kinds[$key], $value),
                'kind' => $kinds[$key],
                'explicit' => $isExplicit,
            ];
        }
    }

    return (object) $entries;
}

/**
 * The reversible text of a value: base64 for raw bytes, true or false, base-10 integers, and 0x
 * with the IEEE-754 bits of a float.
 */
function value_text(string $kind, bool|int|float|string $value): string
{
    return match ($kind) {
        'raw' => base64_encode($value),
        'bool' => $value ? 'true' : 'false',
        'float32' => '0x' . bin2hex(pack('G', $value)),
        'float64' => '0x' . bin2hex(pack('E', $value)),
        default => (string) $value,
    };
}

/** PCRE refuses a subject that is not UTF-8, and it is in every PHP, unlike mbstring. */
function is_utf8(string $bytes): bool
{
    return preg_match('//u', $bytes) === 1;
}
