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

// The canonical form of a metadata changes answer is the HTTP JSON that the fixture
// core/common/fixtures/metadata_changes.json names "expected", with each u64 as decimal text. The
// SDK gives a u64 as an int, or as decimal text above PHP_INT_MAX, and a u128 as decimal text,
// where the JSON has 32 lowercase hex characters.

namespace Iggy\Conformance;

use Iggy\MetadataChangeRecord;
use Iggy\MetadataChanges;
use Iggy\MetadataConsumerGroupCreated;
use Iggy\MetadataConsumerGroupDeleted;
use Iggy\MetadataConsumerGroupItem;
use Iggy\MetadataCurrentItem;
use Iggy\MetadataMemberItem;
use Iggy\MetadataMemberJoined;
use Iggy\MetadataMemberLeft;
use Iggy\MetadataPartitionHandedOver;
use Iggy\MetadataPartitionsChanged;
use Iggy\MetadataPartitionsItem;
use Iggy\MetadataSession;
use Iggy\MetadataSessionClosed;
use Iggy\MetadataStreamChange;
use Iggy\MetadataStreamDeleted;
use Iggy\MetadataTokenChange;
use Iggy\MetadataTokenDeleted;
use Iggy\MetadataTopicChange;
use Iggy\MetadataTopicDeleted;
use Iggy\MetadataTopicItem;
use Iggy\MetadataUnknownChange;
use Iggy\MetadataUnknownItem;
use Iggy\MetadataUserChange;
use Iggy\MetadataUserIdentity;
use Iggy\MetadataUserPermissionsUpdated;

const HEX_BASE = 16;
const U128_HEX_DIGITS = 32;

function metadata_changes(MetadataChanges $changes): array
{
    return [
        'status' => $changes->status->value,
        'phase' => $changes->phase->value,
        'log_id' => $changes->log_id === null ? null : hex128($changes->log_id),
        'oldest_op' => (string) $changes->oldest_op,
        'retained_since' => (string) $changes->retained_since,
        'head_op' => (string) $changes->head_op,
        'next' => $changes->next?->__toString(),
        'has_more' => $changes->has_more,
        'records' => array_map(change_record(...), $changes->records),
        'items' => array_map(current_item(...), $changes->items),
        'current_page_token' => $changes->current_page_token?->__toString(),
    ];
}

function change_record(MetadataChangeRecord $record): array
{
    $change = $record->change;
    $view = [
        'op' => (string) $record->op,
        'ordinal' => $record->ordinal,
        'checksum' => hex128($record->checksum),
        'timestamp' => (string) $record->timestamp,
    ];
    if ($record->actor_user_id !== null) {
        $view['actor_user_id'] = $record->actor_user_id;
    }

    return $view + ($change instanceof MetadataUnknownChange
        ? [
            'group' => (string) $change->group,
            'kind' => (string) $change->kind,
            'body' => base64_encode($change->body),
        ]
        : ['group' => $record->group->value, 'kind' => $record->kind->value] + metadata_body($change));
}

function current_item(MetadataCurrentItem $item): array
{
    $body = $item->body;

    return $body instanceof MetadataUnknownItem
        ? ['group' => (string) $body->group, 'body' => base64_encode($body->body)]
        : ['group' => $item->group->value] + metadata_body($body);
}

function metadata_body(object $body): array
{
    return match (true) {
        $body instanceof MetadataStreamChange => stream_key($body)
            + ['created_at' => (string) $body->created_at, 'name' => $body->name]
            + metadata_options($body),
        $body instanceof MetadataStreamDeleted => stream_key($body)
            + ['created_at' => (string) $body->created_at, 'name' => $body->name]
            + optional('requested_op', $body->requested_op),
        $body instanceof MetadataTopicChange => topic_key($body)
            + [
                'created_at' => (string) $body->created_at,
                'name' => $body->name,
                'partitions_count' => $body->partitions_count,
            ]
            + metadata_options($body),
        $body instanceof MetadataTopicItem => topic_key($body)
            + ['created_at' => (string) $body->created_at, 'name' => $body->name]
            + metadata_options($body),
        $body instanceof MetadataTopicDeleted => topic_key($body)
            + ['created_at' => (string) $body->created_at, 'name' => $body->name]
            + optional('requested_op', $body->requested_op),
        $body instanceof MetadataPartitionsChanged => topic_key($body)
            + [
                'partitions_count' => $body->partitions_count,
                'removed_partition_ids' => $body->removed_partition_ids,
            ]
            + optional('requested_op', $body->requested_op),
        $body instanceof MetadataPartitionsItem => topic_key($body)
            + ['partitions_count' => $body->partitions_count],
        $body instanceof MetadataConsumerGroupCreated => group_key($body)
            + ['name' => $body->name, 'consumer_groups_count' => $body->consumer_groups_count],
        $body instanceof MetadataConsumerGroupDeleted => group_key($body)
            + ['name' => $body->name, 'consumer_groups_count' => $body->consumer_groups_count]
            + optional('requested_op', $body->requested_op),
        $body instanceof MetadataConsumerGroupItem => group_key($body)
            + ['name' => $body->name],
        $body instanceof MetadataMemberJoined => member_key($body)
            + ['members_count' => $body->members_count, 'partition_ids' => $body->partition_ids],
        $body instanceof MetadataMemberLeft => member_key($body)
            + ['members_count' => $body->members_count, 'reason' => $body->reason->value],
        $body instanceof MetadataMemberItem => member_key($body)
            + ['partition_ids' => $body->partition_ids],
        $body instanceof MetadataPartitionHandedOver => group_key($body)
            + ['partition_id' => $body->partition_id]
            + ($body->member_id === null ? [] : ['member_id' => $body->member_id]),
        $body instanceof MetadataUserChange => user_key($body)
            + [
                'username' => $body->username,
                'status' => $body->status,
                'permissions' => permissions($body->permissions),
            ]
            + metadata_options($body),
        $body instanceof MetadataUserIdentity => user_key($body)
            + ['username' => $body->username],
        $body instanceof MetadataUserPermissionsUpdated => user_key($body)
            + [
                'username' => $body->username,
                'permissions' => permissions($body->permissions),
                'reason' => $body->reason->value,
            ],
        $body instanceof MetadataTokenChange => user_key($body)
            + ['name' => $body->name]
            + optional('expiry', $body->expiry),
        $body instanceof MetadataTokenDeleted => user_key($body)
            + ['name' => $body->name, 'reason' => $body->reason->value],
        $body instanceof MetadataSession => session_key($body),
        $body instanceof MetadataSessionClosed => session_key($body)
            + ['reason' => $body->reason->value],
        default => throw new Failure('an unexpected metadata body ' . $body::class),
    };
}

function stream_key(object $body): array
{
    return ['stream_id' => $body->stream_id, 'stream_created_op' => (string) $body->stream_created_op];
}

function topic_key(object $body): array
{
    return stream_key($body)
        + ['topic_id' => $body->topic_id, 'topic_created_op' => (string) $body->topic_created_op];
}

function group_key(object $body): array
{
    return topic_key($body) + ['group_id' => $body->group_id];
}

function member_key(object $body): array
{
    return group_key($body) + ['member_id' => $body->member_id, 'client_id' => hex128($body->client_id)];
}

function user_key(object $body): array
{
    return ['user_id' => $body->user_id, 'user_created_at' => (string) $body->user_created_at];
}

function session_key(object $body): array
{
    return user_key($body)
        + ['client_id' => hex128($body->client_id), 'session' => (string) $body->session];
}

/** A u64 that the JSON leaves out when it has no value. */
function optional(string $name, int|string|null $value): array
{
    return $value === null ? [] : [$name => (string) $value];
}

function metadata_options(object $body): array
{
    return $body->options_unreadable
        ? ['options' => null, 'options_unreadable' => true]
        : ['options' => options($body->options, $body->derived_options)];
}

/** Permissions in the JSON form of get_user, whose maps of streams and topics have ids as keys. */
function permissions(?array $permissions): ?array
{
    if ($permissions === null) {
        return null;
    }
    $stream = static fn (array $stream): array => [
        'topics' => $stream['topics'] === null ? null : (object) $stream['topics'],
    ] + $stream;

    return [
        'global' => $permissions['global'],
        'streams' => $permissions['streams'] === null
            ? null
            : (object) array_map($stream, $permissions['streams']),
    ];
}

/**
 * A u128 from its decimal text as 32 lowercase hex characters. It divides by hand, because PHP has
 * no 128-bit integer without another extension.
 */
function hex128(string $decimal): string
{
    $hex = '';
    while ($decimal !== '') {
        $quotient = '';
        $remainder = 0;
        foreach (str_split($decimal) as $digit) {
            $remainder = $remainder * 10 + (int) $digit;
            $quotient .= intdiv($remainder, HEX_BASE);
            $remainder %= HEX_BASE;
        }
        $hex = dechex($remainder) . $hex;
        $decimal = ltrim($quotient, '0');
    }

    return str_pad($hex, U128_HEX_DIGITS, '0', STR_PAD_LEFT);
}
