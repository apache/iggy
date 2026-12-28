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

namespace Iggy\Conformance;

use Iggy\Client;
use Iggy\Consumer;
use Iggy\MetadataChangeGroup;
use Iggy\OptionsScope;
use Iggy\PageOrder;
use Iggy\PartitionReader;
use Iggy\PendingPoll;
use Iggy\PolledMessages;
use Iggy\PollOptions;
use Iggy\SendMessage;

/**
 * Calls a method of the protocol on a client. A method that the SDK has is a public method of
 * ClientMethods, such as getStream() for get_stream.
 */
function client_call(Client $client, string $method, array $arguments, ?PolledMessages $lastPoll): mixed
{
    $name = lcfirst(str_replace('_', '', ucwords($method, '_')));
    if (!method_exists(ClientMethods::class, $name)) {
        throw new Unsupported("the SDK has no {$method}");
    }

    return (new ClientMethods($client, $lastPoll))->$name(...$arguments);
}

/** Starts a poll that runs on the runtime of the SDK while the agent reads on. */
function start_poll(Client $client, array $arguments): PendingPoll
{
    return $client->startPollMessages(...poll_arguments(...$arguments));
}

/**
 * The methods of a client: each calls the SDK and returns the canonical result. The parameters
 * have the names and the defaults of the arguments in conformance/README.md, so an argument that
 * a method does not know fails the call instead of being ignored.
 */
final readonly class ClientMethods
{
    /** @param ?PolledMessages $lastPoll the SDK result of the last poll_messages of the client */
    public function __construct(private Client $client, private ?PolledMessages $lastPoll)
    {
    }

    public function connect(): void
    {
        $this->client->connect();
    }

    public function disconnect(): void
    {
        $this->client->disconnect();
    }

    public function ping(): void
    {
        $this->client->ping();
    }

    public function loginUser(string $username, string $password): array
    {
        return ['user_id' => $this->client->loginUser($username, $password)->user_id];
    }

    public function logoutUser(): void
    {
        $this->client->logoutUser();
    }

    public function getStream(int|string $stream_id): ?array
    {
        $stream = $this->client->getStream($stream_id);

        return $stream === null ? null : stream_details($stream);
    }

    public function getStreams(): array
    {
        return array_map(stream(...), $this->client->getStreams());
    }

    public function getStreamsPage(
        string $order = 'id',
        bool $descending = false,
        ?int $limit = null,
        ?string $cursor = null,
        ?string $name = null,
    ): array {
        $page = $this->client->getStreamsPage(PageOrder::from($order), $descending, $limit, $cursor, $name);

        return page($page, stream(...));
    }

    public function createStream(string $name, ?string $encryption_key_hex = null): array
    {
        $key = $encryption_key_hex === null ? null : base64_encode(hex_bytes($encryption_key_hex));

        return stream_details($this->client->createStream($name, $key));
    }

    public function updateStream(int|string $stream_id, ?string $name = null, array $reset = []): void
    {
        $this->client->updateStream($stream_id, name: $name, raw_reset: $reset);
    }

    public function deleteStream(int|string $stream_id): void
    {
        $this->client->deleteStream($stream_id);
    }

    public function getTopic(int|string $stream_id, int|string $topic_id): ?array
    {
        $topic = $this->client->getTopic($stream_id, $topic_id);

        return $topic === null ? null : topic_details($topic);
    }

    public function getTopics(int|string $stream_id): array
    {
        return array_map(topic(...), $this->client->getTopics($stream_id));
    }

    public function getTopicsPage(
        int|string $stream_id,
        string $order = 'id',
        bool $descending = false,
        ?int $limit = null,
        ?string $cursor = null,
        ?string $name = null,
    ): array {
        $page = $this->client->getTopicsPage($stream_id, PageOrder::from($order), $descending, $limit, $cursor, $name);

        return page($page, topic(...));
    }

    public function createTopic(
        int|string $stream_id,
        string $name,
        ?int $partitions_count = null,
        ?string $message_expiry = null,
        ?string $max_topic_size = null,
    ): array {
        return topic_details($this->client->createTopic(
            $stream_id,
            $name,
            $partitions_count ?? DEFAULT_PARTITIONS_COUNT,
            message_expiry_micros: topic_limit($message_expiry, 'never'),
            max_topic_size: topic_limit($max_topic_size, 'unlimited'),
        ));
    }

    public function updateTopic(
        int|string $stream_id,
        int|string $topic_id,
        ?string $name = null,
        ?string $message_expiry = null,
        ?string $max_topic_size = null,
        array $reset = [],
    ): void {
        $this->client->updateTopic(
            $stream_id,
            $topic_id,
            name: $name,
            message_expiry_micros: updated_topic_limit($message_expiry, 'never'),
            max_topic_size: updated_topic_limit($max_topic_size, 'unlimited'),
            raw_reset: $reset,
        );
    }

    public function deleteTopic(int|string $stream_id, int|string $topic_id): void
    {
        $this->client->deleteTopic($stream_id, $topic_id);
    }

    public function getPartitionsPage(
        int|string $stream_id,
        int|string $topic_id,
        string $order = 'id',
        bool $descending = false,
        ?int $limit = null,
        ?string $cursor = null,
    ): array {
        $page = $this->client->getPartitionsPage(
            $stream_id,
            $topic_id,
            PageOrder::from($order),
            $descending,
            $limit,
            $cursor,
        );

        return page($page, partition(...));
    }

    public function sendMessages(
        int|string $stream_id,
        int|string $topic_id,
        array|string $partitioning,
        array $messages,
    ): void {
        $this->client->sendMessages(
            $stream_id,
            $topic_id,
            partition_id($partitioning),
            array_map(static fn (array $message): SendMessage => send_message(...$message), $messages),
        );
    }

    public function createConsumerGroup(int|string $stream_id, int|string $topic_id, string $name): array
    {
        return consumer_group($this->client->createConsumerGroup($stream_id, $topic_id, $name));
    }

    public function getConsumerGroup(int|string $stream_id, int|string $topic_id, int|string $group_id): ?array
    {
        $group = $this->client->getConsumerGroup($stream_id, $topic_id, $group_id);

        return $group === null ? null : consumer_group($group);
    }

    public function deleteConsumerGroup(int|string $stream_id, int|string $topic_id, int|string $group_id): void
    {
        $this->client->deleteConsumerGroup($stream_id, $topic_id, $group_id);
    }

    public function getConsumerGroupsPage(
        int|string $stream_id,
        int|string $topic_id,
        string $order = 'id',
        bool $descending = false,
        ?int $limit = null,
        ?string $cursor = null,
        ?string $name = null,
    ): array {
        $page = $this->client->getConsumerGroupsPage(
            $stream_id,
            $topic_id,
            PageOrder::from($order),
            $descending,
            $limit,
            $cursor,
            $name,
        );

        return page($page, consumer_group_summary(...));
    }

    public function storeConsumerOffset(
        array $consumer,
        int|string $stream_id,
        int|string $topic_id,
        int $partition_id,
        string $offset,
    ): void {
        [$id, $isGroup] = consumer_identity($consumer);
        $this->client->storeConsumerOffset(
            $stream_id,
            $topic_id,
            $id,
            $partition_id,
            u64_as_int($offset, 'offset'),
            $isGroup,
        );
    }

    public function getConsumerOffset(
        array $consumer,
        int|string $stream_id,
        int|string $topic_id,
        int $partition_id,
    ): ?array {
        [$id, $isGroup] = consumer_identity($consumer);
        $offset = $this->client->getConsumerOffset($stream_id, $topic_id, $id, $partition_id, $isGroup);

        return $offset === null ? null : consumer_offset($offset);
    }

    public function deleteConsumerOffset(
        array $consumer,
        int|string $stream_id,
        int|string $topic_id,
        int $partition_id,
    ): void {
        [$id, $isGroup] = consumer_identity($consumer);
        $this->client->deleteConsumerOffset($stream_id, $topic_id, $id, $partition_id, $isGroup);
    }

    public function storeConsumerPosition(
        array $consumer,
        int|string $stream_id,
        int|string $topic_id,
        array $checkpoint,
    ): void {
        [$id, $isGroup] = consumer_identity($consumer);
        $this->client->storeConsumerPosition(
            $stream_id,
            $topic_id,
            $id,
            checkpoint($this->lastPoll, ...$checkpoint),
            $isGroup,
        );
    }

    public function deleteConsumerPosition(
        array $consumer,
        int|string $stream_id,
        int|string $topic_id,
        array $checkpoint,
    ): void {
        [$id, $isGroup] = consumer_identity($consumer);
        $this->client->deleteConsumerPosition(
            $stream_id,
            $topic_id,
            $id,
            checkpoint($this->lastPoll, ...$checkpoint),
            $isGroup,
        );
    }

    public function buildReader(
        int|string $stream_id,
        int|string $topic_id,
        array $consumer = DEFAULT_CONSUMER,
        ?array $partitions = null,
        array|string $start = 'next',
        string $max_wait_ms = '0',
        string $commit = 'manual',
    ): PartitionReader {
        [$id, $isGroup] = consumer_identity($consumer);
        $start = strategy($start);
        $options = new PollOptions(
            max_wait_micros: micros($max_wait_ms, 'max_wait_ms'),
            commit: commit_policy($commit),
        );
        if ($isGroup) {
            return $partitions === null
                ? $this->client->groupReader($stream_id, $topic_id, $id, $start, $options)
                : throw new Unsupported('the SDK reads the partitions that a group assigns, not chosen ones');
        }

        return $partitions !== null
            ? $this->client->reader($stream_id, $topic_id, $id, $partitions, $start, $options)
            : throw new Unsupported('the SDK builds a reader of a single consumer only with chosen partitions');
    }

    public function buildConsumer(
        int|string $stream_id,
        int|string $topic_id,
        string $group,
        string $max_wait_ms = '0',
        int $count = 1_000,
        string $commit = 'manual',
    ): Consumer {
        return $this->client->consumerGroup(
            $group,
            $stream_id,
            $topic_id,
            poll_options: new PollOptions(
                count: $count,
                max_wait_micros: micros($max_wait_ms, 'max_wait_ms'),
                commit: commit_policy($commit),
            ),
            create_consumer_group_if_not_exists: false,
        );
    }

    public function resolveOperation(string $operation_id, string $deadline_ms = '30000'): void
    {
        $this->client->resolveOperation($operation_id, micros($deadline_ms, 'deadline_ms'));
    }

    public function abandonOperation(string $operation_id): void
    {
        $this->client->abandonOperation($operation_id);
    }

    public function sendBinaryRequest(int $code, string $payload_hex = ''): array
    {
        return raw_reply($this->client->sendBinaryRequest($code, hex_bytes($payload_hex)));
    }

    public function sendBinaryRequestToReplica(int $code, int $replica, string $payload_hex = ''): array
    {
        return raw_reply($this->client->sendBinaryRequestToReplica($code, hex_bytes($payload_hex), $replica));
    }

    public function createUser(
        string $username,
        string $password,
        ?string $status = null,
        ?array $permissions = null,
    ): array {
        return user_details($this->client->createUser($username, $password, $status, $permissions));
    }

    public function getUser(int|string $user_id): ?array
    {
        $user = $this->client->getUser($user_id);

        return $user === null ? null : user_details($user);
    }

    public function updateUser(int|string $user_id, ?string $username = null, ?string $status = null): void
    {
        $this->client->updateUser($user_id, $username, $status);
    }

    public function deleteUser(int|string $user_id): void
    {
        $this->client->deleteUser($user_id);
    }

    public function getUsersPage(
        string $order = 'id',
        bool $descending = false,
        ?int $limit = null,
        ?string $cursor = null,
        ?string $name = null,
    ): array {
        $page = $this->client->getUsersPage(PageOrder::from($order), $descending, $limit, $cursor, $name);

        return page($page, user(...));
    }

    public function getConnectionInfo(): array
    {
        return ['server_address' => $this->client->getConnectionInfo()->server_address];
    }

    public function getClusterMetadata(): array
    {
        return cluster_metadata($this->client->getClusterMetadata());
    }

    public function retireGeoOrigin(string $origin): void
    {
        $this->client->retireGeoOrigin($origin);
    }

    public function getClusterIdentity(): array
    {
        return cluster_view($this->client->getClusterIdentity());
    }

    public function getClusterMembersPage(string $order = 'id', bool $descending = false, int $limit = 100, ?string $cursor = null): array
    {
        $page = $this->client->getClusterMembersPage(\Iggy\PageOrder::from($order), $descending, $limit, $cursor);

        return cluster_view($page);
    }

    public function getClusterOperation(array|string $selector, string $order = 'id', bool $descending = false, int $limit = 100, ?string $cursor = null): array
    {
        $status = $this->client->getClusterOperation($selector, \Iggy\PageOrder::from($order), $descending, $limit, $cursor);

        return cluster_view($status);
    }

    public function admitClusterNode(
        string $request_id,
        string $expected_revision,
        array $endpoint,
        string $grant_verifier,
        string $expires_at_us,
        ?int $requested_slot = null,
        ?string $rack = null,
    ): array {
        return cluster_view($this->client->admitClusterNode(
            $request_id,
            $expected_revision,
            $endpoint,
            $grant_verifier,
            $expires_at_us,
            $requested_slot,
            $rack,
        ));
    }

    public function cancelClusterOperation(
        string $request_id,
        string $expected_revision,
        string $operation_id,
    ): array {
        return cluster_view($this->client->cancelClusterOperation(
            $request_id,
            $expected_revision,
            $operation_id,
        ));
    }

    public function moveClusterPartition(
        string $request_id,
        string $expected_revision,
        int $stream_id,
        int $topic_id,
        int $partition_id,
        array $target_nodes,
        int $primary_node,
    ): array {
        return cluster_view($this->client->moveClusterPartition(
            $request_id,
            $expected_revision,
            $stream_id,
            $topic_id,
            $partition_id,
            $target_nodes,
            $primary_node,
        ));
    }

    public function evacuateClusterNode(
        string $request_id,
        string $expected_revision,
        int $node_id,
    ): array {
        return cluster_view($this->client->evacuateClusterNode(
            $request_id,
            $expected_revision,
            $node_id,
        ));
    }

    public function redistributeClusterNodes(
        string $request_id,
        string $expected_revision,
        array $node_ids,
    ): array {
        return cluster_view($this->client->redistributeClusterNodes(
            $request_id,
            $expected_revision,
            $node_ids,
        ));
    }

    public function replaceClusterNode(
        string $request_id,
        string $expected_revision,
        int $node_id,
        int $spare_node_id,
    ): array {
        return cluster_view($this->client->replaceClusterNode(
            $request_id,
            $expected_revision,
            $node_id,
            $spare_node_id,
        ));
    }

    public function maintainClusterNode(
        string $request_id,
        string $expected_revision,
        int $node_id,
    ): array {
        return cluster_view($this->client->maintainClusterNode(
            $request_id,
            $expected_revision,
            $node_id,
        ));
    }

    public function promoteMetadataVoters(
        string $request_id,
        string $expected_revision,
        array $nodes,
        int $primary_node,
    ): array {
        return cluster_view($this->client->promoteMetadataVoters(
            $request_id,
            $expected_revision,
            $nodes,
            $primary_node,
        ));
    }

    public function removeMetadataVoter(
        string $request_id,
        string $expected_revision,
        int $node,
        int $primary_node,
    ): array {
        return cluster_view($this->client->removeMetadataVoter(
            $request_id,
            $expected_revision,
            $node,
            $primary_node,
        ));
    }

    public function activateRelease(
        string $request_id,
        string $expected_revision,
        int $source_level,
        int $target_level,
    ): array {
        return cluster_view($this->client->activateRelease(
            $request_id,
            $expected_revision,
            $source_level,
            $target_level,
        ));
    }

    public function describeOptions(string $scope): array
    {
        return array_map(option_spec(...), $this->client->describeOptions(OptionsScope::from($scope)));
    }

    public function getMetadataChanges(array|string $start, array $groups = [], int $limit = 100): array
    {
        // Not one nested call: PHP 8.3.6, which Ubuntu 24.04 has, crashes when a call with a
        // from(...) among its arguments throws inside the arguments of another call.
        $changes = $this->client->getMetadataChanges(
            metadata_start($start),
            array_map(MetadataChangeGroup::from(...), $groups),
            limit: $limit,
        );

        return metadata_changes($changes);
    }
}

/** The arguments of startPollMessages() of the SDK, in their order. */
function poll_arguments(
    int|string $stream_id,
    int|string $topic_id,
    int $partition_id,
    array|string $strategy,
    int $count,
    array $consumer = DEFAULT_CONSUMER,
    string $commit = 'manual',
    string $max_wait_ms = '0',
    int $min_count = 1,
): array {
    [$id, $isGroup] = consumer_identity($consumer);
    $options = new PollOptions(
        count: $count,
        max_wait_micros: micros($max_wait_ms, 'max_wait_ms'),
        min_count: $min_count,
        commit: commit_policy($commit),
    );

    return [$stream_id, $topic_id, $partition_id, $id, strategy($strategy), $options, $isGroup];
}
