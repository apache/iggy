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
use Iggy\ConsumerGroup;
use Iggy\ConsumerGroupDetails;
use Iggy\ConsumerGroupMember;
use Iggy\ConsumerOffsetInfo;
use Iggy\OptionSpec;
use Iggy\Partition;
use Iggy\PolledMessages;
use Iggy\ReceiveMessage;
use Iggy\Stream;
use Iggy\StreamDetails;
use Iggy\Topic;
use Iggy\TopicDetails;
use Iggy\UserHeader;
use Iggy\UserInfo;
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

function consumer_group_summary(ConsumerGroup|ConsumerGroupDetails $group): array
{
    return [
        'id' => $group->id,
        'name' => $group->name,
        'partitions_count' => $group->partitions_count,
        'members_count' => $group->members_count,
    ];
}

function consumer_group(ConsumerGroupDetails $group): array
{
    return consumer_group_summary($group) + [
        'members' => array_map(static fn (ConsumerGroupMember $member): array => [
            'id' => $member->id,
            'partitions_count' => $member->partitions_count,
            'partitions' => $member->partitions,
        ], $group->members),
    ];
}

function consumer_offset(ConsumerOffsetInfo $offset): array
{
    return [
        'partition_id' => $offset->partition_id,
        'current_offset' => (string) $offset->current_offset,
        'stored_offset' => (string) $offset->stored_offset,
    ];
}

function user(UserInfo|UserInfoDetails $user): array
{
    return [
        'id' => $user->id,
        'username' => $user->username,
        'status' => $user->status,
        'created_at' => (string) $user->created_at,
        'options' => options($user),
    ];
}

/** The form has the global permissions only. */
function user_details(UserInfoDetails $user): array
{
    return user($user) + [
        'permissions' => $user->permissions === null ? null : ['global' => $user->permissions['global']],
    ];
}

/** A page of a list: its items in the form of `$item`, and the cursor text of the next page. */
function page(object $page, callable $item): array
{
    return ['items' => array_map($item, $page->items), 'next' => $page->next];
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

function cluster_view(object $value): array
{
    if ($value instanceof \Iggy\ClusterNodeStop) {
        return $value->kind === 'removed'
            ? ['kind' => 'removed', 'node_id' => $value->node_id, 'incarnation' => $value->incarnation, 'decided_op' => $value->decided_op]
            : ['kind' => 'assessed', 'node_id' => $value->node_id, 'safe' => $value->safe, 'primaries' => $value->primaries, 'revision' => $value->revision];
    }
    if ($value instanceof \Iggy\ClusterStoreBlocker) {
        $reason = $value->reason === 'unreadable_segment'
            ? ['unreadable_segment' => ['start_offset' => $value->start_offset]]
            : $value->reason;

        return ['node' => $value->node, 'reason' => $reason];
    }

    return match ($value::class) {
        \Iggy\ClusterIdentity::class => [
            'name' => $value->name,
            'geo_origin' => $value->geo_origin,
            'cluster_uid' => $value->cluster_uid,
        ],
        \Iggy\ClusterNodeEndpoint::class => [
            'name' => $value->name,
            'ip' => $value->ip,
            'tcp' => $value->tcp,
            'quic' => $value->quic,
            'http' => $value->http,
            'websocket' => $value->websocket,
            'replica' => $value->replica,
        ],
        \Iggy\ClusterObservation::class => [
            'observer' => $value->observer,
            'observer_role' => $value->observer_role,
            'metadata_view' => $value->metadata_view,
            'configuration_epoch' => $value->configuration_epoch,
            'served_at' => $value->served_at,
        ],
        \Iggy\MemberObservation::class => [
            'reachability' => $value->reachability,
            'ready' => $value->ready,
            'answer_age' => $value->answer_age,
        ],
        \Iggy\ClusterMember::class => [
            'node_id' => $value->node_id,
            'endpoint' => cluster_view($value->endpoint),
            'rack' => $value->rack,
            'intent' => $value->intent,
            'committed_role' => $value->committed_role,
            'storage_incarnation' => $value->storage_incarnation,
            'observation' => cluster_view($value->observation),
        ],
        \Iggy\ClusterMemberPage::class => [
            'items' => array_map(cluster_view(...), $value->items),
            ...($value->next === null ? [] : ['next' => $value->next]),
        ],
        \Iggy\ClusterMembers::class => [
            'cluster_id' => $value->cluster_id,
            'revision' => $value->revision,
            'observation' => cluster_view($value->observation),
            'active_operation' => $value->active_operation,
            'members' => cluster_view($value->members),
        ],
        \Iggy\ClusterActivationBlocker::class => [
            'reason' => $value->reason,
            'namespace' => $value->namespace,
            'incarnation' => $value->incarnation,
            'configuration_epoch' => $value->configuration_epoch,
            'node_id' => $value->node_id,
            'storage_incarnation' => $value->storage_incarnation,
        ],
        \Iggy\ClusterActivationStatus::class => [
            'source_level' => $value->source_level,
            'target_level' => $value->target_level,
            'groups_total' => $value->groups_total,
            'groups_crossed' => $value->groups_crossed,
            'used_entries' => $value->used_entries,
            'reserved_entries' => $value->reserved_entries,
            'remaining_entries' => $value->remaining_entries,
            'used_bytes' => $value->used_bytes,
            'reserved_bytes' => $value->reserved_bytes,
            'remaining_bytes' => $value->remaining_bytes,
            ...($value->blocker === null ? [] : ['blocker' => cluster_view($value->blocker)]),
        ],
        \Iggy\ClusterPlacementStatus::class => [
            'phase' => $value->phase,
            'operation_revision' => $value->operation_revision,
            'subject_nodes' => $value->subject_nodes,
            'awaiting_voters' => $value->awaiting_voters,
            'groups_remaining' => $value->groups_remaining,
            'moves_in_flight' => $value->moves_in_flight,
            'moves_started' => $value->moves_started,
            'moves_completed' => $value->moves_completed,
            'moves_abandoned' => $value->moves_abandoned,
            'last_progress_op' => $value->last_progress_op,
            'blocked_group' => $value->blocked_group,
            'blocked_node' => $value->blocked_node,
            'choices' => $value->choices,
            'cancellable' => $value->cancellable,
            'stop' => $value->stop === null ? null : cluster_view($value->stop),
        ],
        \Iggy\ClusterMetadataTransition::class => [
            'phase' => $value->phase,
            'target_epoch' => $value->target_epoch,
            'source_voters' => $value->source_voters,
            'target_voters' => $value->target_voters,
            'primary_node' => $value->primary_node,
            'staged_nodes' => $value->staged_nodes,
            'cut_op' => $value->cut_op,
            'confirm_op' => $value->confirm_op,
        ],
        \Iggy\ClusterGroupMovement::class => [
            'phase' => $value->phase,
            'operation_id' => $value->operation_id,
            'target_epoch' => $value->target_epoch,
            'target_nodes' => $value->target_nodes,
            'primary_node' => $value->primary_node,
            'cut_op' => $value->cut_op,
            'confirm_op' => $value->confirm_op,
            'witnesses_needed' => $value->witnesses_needed,
            'witnesses_present' => $value->witnesses_present,
            'missing_nodes' => $value->missing_nodes,
            'released_nodes' => $value->released_nodes,
            ...($value->store_blocker === null ? [] : ['store_blocker' => cluster_view($value->store_blocker)]),
        ],
        \Iggy\ClusterGroupActivation::class => [
            'barrier_op' => $value->barrier_op,
            'crossed' => $value->crossed,
        ],
        \Iggy\ClusterGroupProgress::class => [
            'namespace' => $value->namespace,
            'created_revision' => $value->created_revision,
            'view' => $value->view,
            'commit' => $value->commit,
            'age' => $value->age,
            'stale' => $value->stale,
            'movement' => $value->movement === null ? null : cluster_view($value->movement),
            ...($value->activation === null ? [] : ['activation' => cluster_view($value->activation)]),
        ],
        \Iggy\ClusterGroupPage::class => [
            'items' => array_map(cluster_view(...), $value->items),
            ...($value->next === null ? [] : ['next' => $value->next]),
        ],
        \Iggy\ClusterOperation::class => [
            'operation_id' => $value->operation_id,
            'request_id' => $value->request_id,
            'kind' => $value->kind,
            'state' => $value->state,
            'revision' => $value->revision,
            'node_id' => $value->node_id,
            'created_at' => $value->created_at,
            'expires_at' => $value->expires_at,
            'updated_op' => $value->updated_op,
            'bound_incarnation' => $value->bound_incarnation,
            'blocker' => $value->blocker,
            'observation' => cluster_view($value->observation),
            'placement' => $value->placement === null ? null : cluster_view($value->placement),
            'metadata' => $value->metadata === null ? null : cluster_view($value->metadata),
            ...($value->activation === null ? [] : ['activation' => cluster_view($value->activation)]),
            'groups' => cluster_view($value->groups),
        ],
        \Iggy\ClusterMutation::class => [
            'operation_id' => $value->operation_id,
            'revision' => $value->revision,
            'node_id' => $value->node_id,
            'existing' => $value->existing,
        ],
    };
}
