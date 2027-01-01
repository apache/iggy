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


// Stubs for iggy_php

namespace Iggy {
    /**
     * When `CommitPolicy::auto()` stores. It also stores on close, on shutdown and before a
     * rebalance takes a partition away. A store only moves forward.
     */
    class AutoCommit {
        /**
         * Stores the latest counted position every `interval_micros`, when it moved, and also on
         * the event `every`. A message counts as `after` says, `CommitAfter::Processing` when null.
         * Throws for a zero interval, and without an interval and an event, which would store
         * only on close.
         *
         * @param mixed $interval_micros
         * @param \Iggy\CommitEvery|null $every
         * @param \Iggy\CommitAfter|null $after
         */
        public function __construct(mixed $interval_micros = null, ?\Iggy\CommitEvery $every = null, ?\Iggy\CommitAfter $after = null) {}

        /**
         * Every 10,000 messages or every 5 seconds, whichever comes first, after processing.
         *
         * @return \Iggy\AutoCommit
         */
        public static function default(): \Iggy\AutoCommit {}
    }

    /**
     * A PHP class representing the position after one delivered message.
     *
     * A commit stores its offset, so it covers every earlier message of the partition.
     */
    class Checkpoint {
        /**
         * The offset of the delivered message, which a commit stores.
         *
         * @var int
         */
        public readonly int $offset;

        public readonly int $partition_id;

        public function __construct() {}
    }

    /**
     * A PHP class representing the Iggy client.
     */
    class Client {
        /**
         * Constructs a new `IggyClient` from a TCP server address.
         *
         * `$client_rack` names the rack, or zone, of the client. A partition reader and a consumer
         * without a group then read from an in-sync replica in this rack, unless they store offsets
         * on read or start from a stored one, and balanced sends prefer the partitions whose primary
         * is in it. The rack needs the `read_topic` permission to list the in-sync replicas.
         *
         * @param string|null $conn
         * @param mixed $pending_operations
         * @param string|null $client_rack
         */
        public function __construct(?string $conn = null, mixed $pending_operations = null, ?string $client_rack = null) {}

        /**
         * Releases a retained operation without claiming whether it committed. If a definitive late
         * binary reply already released a fetch block, this throws `OperationNotRetained` (14008).
         *
         * @param string $operation_id
         * @return void
         */
        public function abandonOperation(string $operation_id): void {}

        /**
         * Retry with the same request ID, expected revision and arguments.
         *
         * @param string $request_id
         * @param mixed $expected_revision
         * @param mixed $source_level
         * @param mixed $target_level
         * @return \Iggy\ClusterMutation
         */
        public function activateRelease(string $request_id, mixed $expected_revision, mixed $source_level, mixed $target_level): \Iggy\ClusterMutation {}

        /**
         * Admits a learner. The `$endpoint` array requires strings `name` and `ip` and the `replica` port. Optional `tcp`, `quic`, `http` and `websocket` ports default to zero. Pass `$expires_at` as Unix microseconds, as an integer or a decimal string.
         * Retry with the same request ID, expected revision and arguments.
         *
         * @param string $request_id
         * @param mixed $expected_revision
         * @param array $endpoint
         * @param string $grant_verifier
         * @param mixed $expires_at
         * @param mixed $requested_slot
         * @param string|null $rack
         * @return \Iggy\ClusterMutation
         */
        public function admitClusterNode(string $request_id, mixed $expected_revision, array $endpoint, string $grant_verifier, mixed $expires_at, mixed $requested_slot = null, ?string $rack = null): \Iggy\ClusterMutation {}

        /**
         * Retry with the same request ID, expected revision and arguments.
         *
         * @param string $request_id
         * @param mixed $expected_revision
         * @param mixed $operation_id
         * @return \Iggy\ClusterMutation
         */
        public function cancelClusterOperation(string $request_id, mixed $expected_revision, mixed $operation_id): \Iggy\ClusterMutation {}

        /**
         * Connects the `IggyClient` to its service.
         *
         * @return void
         */
        public function connect(): void {}

        /**
         * Creates and initializes a standalone consumer of `partitions`, identified by `name`: it
         * stores its offsets under that consumer name and joins no group. `partitions` must not be
         * empty. The other arguments are those of `consumerGroup()`.
         *
         * @param string $name
         * @param mixed $stream
         * @param mixed $topic
         * @param array $partitions
         * @param \Iggy\PollingStrategy|null $polling_strategy
         * @param \Iggy\PollOptions|null $poll_options
         * @param mixed $prefetch_bytes
         * @param mixed $prefetch_messages
         * @param mixed $polling_retry_interval_micros
         * @param mixed $init_retries
         * @param mixed $init_retry_interval_micros
         * @param bool $allow_replay
         * @return \Iggy\Consumer
         */
        public function consumer(string $name, mixed $stream, mixed $topic, array $partitions, ?\Iggy\PollingStrategy $polling_strategy = null, ?\Iggy\PollOptions $poll_options = null, mixed $prefetch_bytes = null, mixed $prefetch_messages = null, mixed $polling_retry_interval_micros = null, mixed $init_retries = null, mixed $init_retry_interval_micros = null, bool $allow_replay = false): \Iggy\Consumer {}

        /**
         * Creates and initializes a consumer group consumer.
         *
         * `stream` and `topic` are an int id or a string name. The member reads the partitions that
         * the server assigns to it. `polling_strategy` is the start of a partition without a stored
         * offset, `PollingStrategy::next()` when null, and a continuation is refused. `poll_options`
         * defaults to a wait of 5 seconds for up to 1000 messages per request: a consumer that waits
         * 0 polls an idle topic in a busy loop.
         * The `commit` of `poll_options` says when offsets are stored. `CommitPolicy::manual()`, the
         * default, stores nothing: commit checkpoints after processing, or each restart reads the
         * same messages again. With `CommitPolicy::onRead()` the server stores the offset of each
         * batch that it reads, and `CommitPolicy::auto()` stores counted positions.
         * `prefetch_bytes` and `prefetch_messages` are those of `reader()`.
         *
         * @param string $name
         * @param mixed $stream
         * @param mixed $topic
         * @param \Iggy\PollingStrategy|null $polling_strategy
         * @param \Iggy\PollOptions|null $poll_options
         * @param mixed $prefetch_bytes
         * @param mixed $prefetch_messages
         * @param bool $create_consumer_group_if_not_exists
         * @param mixed $polling_retry_interval_micros
         * @param mixed $init_retries
         * @param mixed $init_retry_interval_micros
         * @param bool $allow_replay
         * @return \Iggy\Consumer
         */
        public function consumerGroup(string $name, mixed $stream, mixed $topic, ?\Iggy\PollingStrategy $polling_strategy = null, ?\Iggy\PollOptions $poll_options = null, mixed $prefetch_bytes = null, mixed $prefetch_messages = null, bool $create_consumer_group_if_not_exists = true, mixed $polling_retry_interval_micros = null, mixed $init_retries = null, mixed $init_retry_interval_micros = null, bool $allow_replay = false): \Iggy\Consumer {}

        /**
         * Creates a consumer group and returns its details. `consumerGroup()` creates a missing group
         * by itself.
         *
         * @param mixed $stream_id
         * @param mixed $topic_id
         * @param string $name
         * @return \Iggy\ConsumerGroupDetails
         */
        public function createConsumerGroup(mixed $stream_id, mixed $topic_id, string $name): \Iggy\ConsumerGroupDetails {}

        /**
         * Creates a new stream and returns its details.
         *
         * `encryption_key` is the stream's own data key: 32 random bytes as canonical padded
         * standard base64, for example `base64_encode(random_bytes(32))`. Raw bytes or any other
         * text are refused before anything is sent. The key travels in the request, so protecting
         * it in transit with TLS is the caller's responsibility. It is marked
         * `#[\SensitiveParameter]`, so exception traces never hold it. The server stores it wrapped
         * and never returns it, reads report only its source and fingerprints. Without a key, a
         * server with encryption enabled generates one. `raw` sends string-valued keys this
         * build does not know, and the server decides whether to accept them. It is marked
         * `#[\SensitiveParameter]` too, because an unknown key may hold a secret.
         *
         * @param string $name
         * @param string|null $encryption_key
         * @param array|null $raw
         * @return \Iggy\StreamDetails
         */
        public function createStream(string $name, ?string $encryption_key = null, ?array $raw = null): \Iggy\StreamDetails {}

        /**
         * Creates a topic and returns its details.
         * Every partition reports one empty segment, with its offset, size and message count at 0.
         *
         * Every option left null resolves against the server default at admission. The 64-bit
         * sizes and durations take an int or a decimal string, so never-expire and unlimited
         * (18446744073709551615) can be sent. `raw` sends string-valued keys this build does not
         * know, and the server decides whether to accept them. It is marked
         * `#[\SensitiveParameter]`, because an unknown key may hold a secret.
         *
         * `replication_factor` is how many nodes store each partition, 1 to 32 and at most the
         * cluster's node count. Null lets the server's `[cluster] default_replication_factor` apply:
         * every node unless an operator set a number. A write commits on a quorum of these nodes, so
         * 2 keeps two copies but stops accepting writes while either node is down. The server
         * rejects an out-of-range value with `InvalidReplicationFactor`.
         *
         * `segment_max_age_micros` starts a new segment once a batch arrives this long after the
         * active segment's first batch, at least 10 minutes. 18446744073709551615 and null roll
         * segments by size alone. The server refuses a duration together with
         * `preallocate_segments`. It follows `raw`, so positional calls written before it existed
         * keep their meaning, and so do the options below.
         *
         * `tiered_storage` moves sealed segments to the object store. Null leaves it off, and the
         * server refuses true with `Feature is unavailable` until it tiers topics.
         * `local_retention_age_micros` is how long a tiered topic keeps an uploaded segment on local
         * disk, one day when null, and `local_retention_size` caps the uploaded segments it keeps
         * there, unlimited when null. The server refuses an age above a finite message expiry and a
         * size above a finite `max_topic_size`.
         *
         * `topic_type` is `normal` or `geo`, and null creates a normal topic. A geo topic's messages
         * also become readable in the other datacenters through the object store. A geo topic needs
         * an object store on every node of the cluster: while one is not ready, the server refuses
         * `geo` with `Feature is unavailable`. A geo topic refuses an encrypted stream, and tiered
         * storage outside the `geo_link` mode, keeps its name and every option but its mode, its
         * local retention, the durations and the read cache settings below, and can add partitions
         * but never delete one.
         * `geo_mode` says how a geo topic writes its messages, `geo`, `geo_tiered` or `geo_link`,
         * and null resolves to `geo` there. `geo_link` needs a `[geo] origin` on the cluster, and an
         * object store only for `tiered_storage`. Every mode fixes both durabilities to `persisted`. A
         * topic update switches a geo topic between `geo` and `geo_tiered`. The server refuses any
         * mode on a normal topic.
         *
         * The six durations after `geo_mode` override, for a geo topic, the server settings of the
         * same name on each node: `[tiered_storage] fresh_upload_interval` (at most 10 s) and the
         * `[geo]` settings `consumer_offset_upload_interval` (at most 1 s, 0 answers an offset store
         * at its local commit), `positions_publish_interval` and `tombstone_grace` (above 0),
         * `positions_resume_timeout` (0 waits for no peer) and `long_term_rewrite_max_interval` (at
         * least 1 s). Each takes an int or a decimal string of microseconds. 0 is sent as a value,
         * and null leaves the server setting in force. The server refuses any of them on a normal
         * topic with `Invalid option value`.
         *
         * `read_cache_size` and `read_ahead`, after the durations, go on any topic and override the
         * `[tiered_storage]` settings of the same name on each node. `read_cache_size` is the memory
         * each node keeps for what the topic's reads fetch from the object store, divided between
         * its partitions: a limit within the read cache of each partition's shard, not a
         * reservation. 0 keeps nothing they fetch, otherwise it is at least 512 KiB. `read_ahead` is
         * the most bytes readahead fetches in front of a sequential reader of the topic. 0 turns
         * readahead off, otherwise it is at least 128 KiB and at most an eighth of a
         * `read_cache_size` above 0. Each takes an int or a decimal string of bytes. 0 is sent as a
         * value, and null leaves the server setting in force. The server refuses a value out of
         * range with `Invalid option value`.
         *
         * @param mixed $stream
         * @param string $name
         * @param int $partitions_count
         * @param string|null $compression_algorithm
         * @param mixed $message_expiry_micros
         * @param mixed $max_topic_size
         * @param mixed $segment_size
         * @param \Iggy\Durability|null $durability
         * @param \Iggy\Durability|null $consumer_offset_durability
         * @param mixed $messages_required_to_save
         * @param mixed $size_of_messages_required_to_save
         * @param bool|null $preallocate_segments
         * @param string|null $partition_resize_policy
         * @param mixed $replication_factor
         * @param array|null $raw
         * @param mixed $segment_max_age_micros
         * @param bool|null $tiered_storage
         * @param mixed $local_retention_age_micros
         * @param mixed $local_retention_size
         * @param string|null $topic_type
         * @param string|null $geo_mode
         * @param mixed $fresh_upload_interval_micros
         * @param mixed $consumer_offset_upload_interval_micros
         * @param mixed $positions_publish_interval_micros
         * @param mixed $tombstone_grace_micros
         * @param mixed $positions_resume_timeout_micros
         * @param mixed $long_term_rewrite_max_interval_micros
         * @param mixed $read_cache_size
         * @param mixed $read_ahead
         * @return \Iggy\TopicDetails
         */
        public function createTopic(mixed $stream, string $name, int $partitions_count, ?string $compression_algorithm = null, mixed $message_expiry_micros = null, mixed $max_topic_size = null, mixed $segment_size = null, ?\Iggy\Durability $durability = null, ?\Iggy\Durability $consumer_offset_durability = null, mixed $messages_required_to_save = null, mixed $size_of_messages_required_to_save = null, ?bool $preallocate_segments = null, ?string $partition_resize_policy = null, mixed $replication_factor = null, ?array $raw = null, mixed $segment_max_age_micros = null, ?bool $tiered_storage = null, mixed $local_retention_age_micros = null, mixed $local_retention_size = null, ?string $topic_type = null, ?string $geo_mode = null, mixed $fresh_upload_interval_micros = null, mixed $consumer_offset_upload_interval_micros = null, mixed $positions_publish_interval_micros = null, mixed $tombstone_grace_micros = null, mixed $positions_resume_timeout_micros = null, mixed $long_term_rewrite_max_interval_micros = null, mixed $read_cache_size = null, mixed $read_ahead = null): \Iggy\TopicDetails {}

        /**
         * Creates a user and returns its details.
         *
         * `status` is `active` or `inactive`, and null creates an active user. `permissions` are
         * nested arrays in the shape of `UserInfoDetails::$permissions`, for example
         * `['global' => ['read_streams' => true], 'streams' => [1 => ['send_messages' => true]]]`.
         * The `streams` are keyed by stream id, and the `topics` of a stream by topic id. A flag that
         * they leave out is false, an unknown name is refused, and null gives the user no
         * permissions. A stream or a topic that they name must exist. `raw` sends string-valued keys
         * this build does not know, and the server decides whether to accept them. The password and
         * `raw` are marked `#[\SensitiveParameter]`, so exception traces never hold them.
         *
         * @param string $username
         * @param string $password
         * @param string|null $status
         * @param array|null $permissions
         * @param array|null $raw
         * @return \Iggy\UserInfoDetails
         */
        public function createUser(string $username, string $password, ?string $status = null, ?array $permissions = null, ?array $raw = null): \Iggy\UserInfoDetails {}

        /**
         * Deletes a consumer group by id or name.
         *
         * @param mixed $stream_id
         * @param mixed $topic_id
         * @param mixed $group_id
         * @return void
         */
        public function deleteConsumerGroup(mixed $stream_id, mixed $topic_id, mixed $group_id): void {}

        /**
         * Deletes the offset stored on `partition_id` for a standalone consumer, or for a consumer
         * group when `group` is true. Throws `ConsumerOffsetNotFound` (3021) when nothing is stored.
         * Prefer `deleteConsumerPosition()` with a checkpoint.
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param mixed $consumer
         * @param int $partition_id
         * @param bool|null $group
         * @return void
         */
        public function deleteConsumerOffset(mixed $stream, mixed $topic, mixed $consumer, int $partition_id, ?bool $group = null): void {}

        /**
         * Deletes the stored offset of the partition of a checkpoint for a standalone consumer, or
         * for a consumer group when `group` is true, under the partition history that delivered
         * the checkpoint. The offset of the checkpoint is not used.
         *
         * Throws `HistoryUnavailable` (87) after the partition was deleted and created again,
         * `ConsumerGroupPartitionNotOwned` (5009) after its consumer group owner changed, and
         * `ConsumerOffsetNotFound` (3021) when no offset is stored. HTTP sends no partition history,
         * so there the server deletes the offset of the history it holds.
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param mixed $consumer
         * @param \Iggy\Checkpoint $checkpoint
         * @param bool|null $group
         * @return void
         */
        public function deleteConsumerPosition(mixed $stream, mixed $topic, mixed $consumer, \Iggy\Checkpoint $checkpoint, ?bool $group = null): void {}

        /**
         * Deletes a stream by id or name.
         *
         * @param mixed $stream_id
         * @return void
         */
        public function deleteStream(mixed $stream_id): void {}

        /**
         * Deletes a topic by stream and topic id/name.
         *
         * @param mixed $stream_id
         * @param mixed $topic_id
         * @return void
         */
        public function deleteTopic(mixed $stream_id, mixed $topic_id): void {}

        /**
         * Deletes a user by id or username. Its sessions end.
         *
         * @param mixed $user_id
         * @return void
         */
        public function deleteUser(mixed $user_id): void {}

        /**
         * Derives the verifier for a 32-digit hexadecimal cluster ID and a `JoinGrantSecret` or its 64-digit hexadecimal value.
         *
         * @param string $cluster_id
         * @param mixed $secret
         * @return string
         */
        public static function deriveJoinGrantVerifier(string $cluster_id, mixed $secret): string {}

        /**
         * The server's option catalog for one resource: each key's kind and whether an update
         * may set or reset it, whether it is secret, read-only or critical.
         *
         * @param \Iggy\OptionsScope $scope
         * @return array
         */
        public function describeOptions(\Iggy\OptionsScope $scope): array {}

        /**
         * Closes binary connections and clears the session. Call `connect()` to reconnect. Configured credentials can sign the client in again. Without them, call `loginUser()` explicitly. HTTP keeps its token. Repeated calls are safe.
         *
         * A binary `CommitPolicy::onRead()` poll interrupted by disconnect throws `FetchProgressUncertain` (14010). The closed link cannot deliver a late reply. The partition stays blocked across reconnects with `PartitionLaneBlocked` (14009) until `abandonOperation()` releases it.
         *
         * @return void
         */
        public function disconnect(): void {}

        /**
         * Fingerprint of a stream key given as canonical padded standard base64 of 32 bytes, the
         * value `StreamDetails::$encryption_key_fingerprint` reports for a stream created with it.
         * The key is marked `#[\SensitiveParameter]`, so exception traces never hold it.
         *
         * @param string $key
         * @return string
         */
        public static function encryptionKeyFingerprint(string $key): string {}

        /**
         * Retry with the same request ID, expected revision and arguments.
         *
         * @param string $request_id
         * @param mixed $expected_revision
         * @param mixed $node_id
         * @return \Iggy\ClusterMutation
         */
        public function evacuateClusterNode(string $request_id, mixed $expected_revision, mixed $node_id): \Iggy\ClusterMutation {}

        /**
         * Constructs a new `IggyClient` from a connection string.
         *
         * The string is marked `#[\SensitiveParameter]`, so exception traces never hold it.
         *
         * @param string $connection_string
         * @return \Iggy\Client
         */
        public static function fromConnectionString(string $connection_string): \Iggy\Client {}

        /**
         * Generates a nonzero request ID of 32 hexadecimal digits.
         *
         * @return string
         */
        public static function generateClusterRequestId(): string {}

        /**
         * Generates a join secret. Call `exposeHex()` once to configure the joining node.
         *
         * @return \Iggy\JoinGrantSecret
         */
        public static function generateJoinGrantSecret(): \Iggy\JoinGrantSecret {}

        /**
         * Creates and initializes a consumer group that reads a geo topic together with its shadow
         * topics, the topics in this cluster that serve the logs of the other datacenters.
         *
         * `stream` and `topic` name the topic in this cluster, and the consumer joins a group called
         * `name` on each topic. `sources` says which of these topics it reads, `GeoSources::Both`
         * when null, and `discovery_interval_micros` how often it looks for shadow topics that
         * appeared or went away, 5 seconds when null. The other arguments are those of
         * `consumerGroup()` and apply to the consumer of each topic. The call waits for the group of
         * the topic in this cluster and not for those of the shadow topics. It always creates a
         * missing group on a shadow topic. `create_consumer_group_if_not_exists` decides about the
         * one on the topic in this cluster.
         *
         * It throws `InvalidConfiguration` (2) when it reads the topic in this cluster and that is
         * not a geo topic or its stream is a shadow stream, and `FeatureUnavailable` (5) over HTTP.
         *
         * @param string $name
         * @param mixed $stream
         * @param mixed $topic
         * @param \Iggy\GeoSources|null $sources
         * @param mixed $discovery_interval_micros
         * @param \Iggy\PollingStrategy|null $polling_strategy
         * @param \Iggy\PollOptions|null $poll_options
         * @param mixed $prefetch_bytes
         * @param mixed $prefetch_messages
         * @param bool $create_consumer_group_if_not_exists
         * @param mixed $polling_retry_interval_micros
         * @param mixed $init_retries
         * @param mixed $init_retry_interval_micros
         * @param bool $allow_replay
         * @return \Iggy\GeoConsumer
         */
        public function geoConsumerGroup(string $name, mixed $stream, mixed $topic, ?\Iggy\GeoSources $sources = null, mixed $discovery_interval_micros = null, ?\Iggy\PollingStrategy $polling_strategy = null, ?\Iggy\PollOptions $poll_options = null, mixed $prefetch_bytes = null, mixed $prefetch_messages = null, bool $create_consumer_group_if_not_exists = true, mixed $polling_retry_interval_micros = null, mixed $init_retries = null, mixed $init_retry_interval_micros = null, bool $allow_replay = false): \Iggy\GeoConsumer {}

        /**
         * Reads the name, the geo origin and the cluster uid of the cluster that the client talks
         * to. Compare them with what you expect before you trust the cluster behind an address.
         *
         * @return \Iggy\ClusterIdentity
         */
        public function getClusterIdentity(): \Iggy\ClusterIdentity {}

        /**
         * Reads a page of members. Pass the returned revision as `$expected_revision` when changing membership.
         *
         * @param \Iggy\PageOrder|null $order
         * @param bool $descending
         * @param mixed $limit
         * @param string|null $cursor
         * @return \Iggy\ClusterMembers
         */
        public function getClusterMembersPage(?\Iggy\PageOrder $order = null, bool $descending = false, mixed $limit = null, ?string $cursor = null): \Iggy\ClusterMembers {}

        /**
         * Reads the nodes of the cluster with their addresses, roles and states.
         *
         * @return \Iggy\ClusterMetadata
         */
        public function getClusterMetadata(): \Iggy\ClusterMetadata {}

        /**
         * Reads one page of group progress. Pass `'active'`, `['operation' => $operation_id]` or `['request' => $request_id]` as `$selector`. An operation ID is an unsigned integer or a decimal string. A request ID has 32 hexadecimal digits.
         *
         * @param mixed $selector
         * @param \Iggy\PageOrder|null $order
         * @param bool $descending
         * @param mixed $limit
         * @param string|null $cursor
         * @return \Iggy\ClusterOperation
         */
        public function getClusterOperation(mixed $selector, ?\Iggy\PageOrder $order = null, bool $descending = false, mixed $limit = null, ?string $cursor = null): \Iggy\ClusterOperation {}

        /**
         * The transport of the client and the address of the server that it talks to now. A client
         * that connected to a follower moves to the metadata leader, and this is how to see where
         * it went.
         *
         * @return \Iggy\ConnectionInfo
         */
        public function getConnectionInfo(): \Iggy\ConnectionInfo {}

        /**
         * Gets a consumer group with its members by id or name, or null when it does not exist.
         *
         * @param mixed $stream_id
         * @param mixed $topic_id
         * @param mixed $group_id
         * @return \Iggy\ConsumerGroupDetails|null
         */
        public function getConsumerGroup(mixed $stream_id, mixed $topic_id, mixed $group_id): ?\Iggy\ConsumerGroupDetails {}

        /**
         * Reads one page of the consumer groups of a topic. Group ids follow creation, so both
         * orders walk by id. The other arguments are those of `getStreamsPage()`.
         *
         * @param mixed $stream_id
         * @param mixed $topic_id
         * @param \Iggy\PageOrder|null $order
         * @param bool $descending
         * @param mixed $limit
         * @param string|null $cursor
         * @param string|null $name
         * @return \Iggy\ConsumerGroupsPage
         */
        public function getConsumerGroupsPage(mixed $stream_id, mixed $topic_id, ?\Iggy\PageOrder $order = null, bool $descending = false, mixed $limit = null, ?string $cursor = null, ?string $name = null): \Iggy\ConsumerGroupsPage {}

        /**
         * Returns the offset stored on `partition_id` for a standalone consumer, or for a consumer
         * group when `group` is true, or null when nothing is stored. In a cluster the node of the
         * connection answers from its own replica, which can lag a store that just returned.
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param mixed $consumer
         * @param int $partition_id
         * @param bool|null $group
         * @return \Iggy\ConsumerOffsetInfo|null
         */
        public function getConsumerOffset(mixed $stream, mixed $topic, mixed $consumer, int $partition_id, ?bool $group = null): ?\Iggy\ConsumerOffsetInfo {}

        /**
         * Reads one page of the metadata change log, or of the current state.
         *
         * Needs root or the global `manage_servers` permission. `groups` takes
         * `Iggy\MetadataChangeGroup` cases, empty for every group, and a current state scan
         * needs the parent groups of each group. `since` and `until` are microseconds as an int
         * or a decimal string, and only apply to `earliest` and `after`. `limit` is 1 to 1000,
         * 100 when null. A query the server would refuse throws `Invalid command` (code 3)
         * before anything is sent.
         *
         * @param \Iggy\MetadataChangeStart $start
         * @param array $groups
         * @param mixed $since
         * @param mixed $until
         * @param mixed $limit
         * @return \Iggy\MetadataChanges
         */
        public function getMetadataChanges(\Iggy\MetadataChangeStart $start, array $groups = [], mixed $since = null, mixed $until = null, mixed $limit = null): \Iggy\MetadataChanges {}

        /**
         * Reads one page of the partitions of a topic. Partition ids follow creation, so both
         * orders walk by id. The other arguments are those of `getStreamsPage()` except `name`,
         * because a partition has no name.
         *
         * @param mixed $stream_id
         * @param mixed $topic_id
         * @param \Iggy\PageOrder|null $order
         * @param bool $descending
         * @param mixed $limit
         * @param string|null $cursor
         * @return \Iggy\PartitionsPage
         */
        public function getPartitionsPage(mixed $stream_id, mixed $topic_id, ?\Iggy\PageOrder $order = null, bool $descending = false, mixed $limit = null, ?string $cursor = null): \Iggy\PartitionsPage {}

        /**
         * Gets a stream by id or name.
         *
         * Over TCP, QUIC and WebSocket, a stream with too many topics for one reply throws
         * `ReplyTooLarge` (97), and the connection stays usable. `getTopicsPage()` reads its topics
         * page by page.
         *
         * @param mixed $stream_id
         * @return \Iggy\StreamDetails|null
         */
        public function getStream(mixed $stream_id): ?\Iggy\StreamDetails {}

        /**
         * Reads all the streams the caller may read, in id order.
         *
         * The list is read page by page, so it is not one consistent read: a stream that someone
         * creates or deletes during the read can appear or not appear. `getStreamsPage()` reads the
         * list one page at a time.
         *
         * @return array
         */
        public function getStreams(): array {}

        /**
         * Reads one page of the streams the caller may read.
         *
         * `order` is `Iggy\PageOrder::Id` when null, and `descending` reverses it. `limit` is 1 to
         * 1000, 100 when null. `cursor` is the `next` of the previous page, null for the first
         * page. `name` keeps the streams whose name holds the text, case-sensitive, and is 1 to
         * 255 bytes. A query outside these ranges, or a cursor text that the client cannot read,
         * throws `Invalid command` (code 3) before anything is sent. The server refuses a cursor
         * that does not fit the query with the same error, which HTTP reports as code 300. A
         * `limit` that is not an integer, or that does not fit an unsigned 32-bit integer, throws
         * `IggyException` with code 0 from the argument check.
         *
         * @param \Iggy\PageOrder|null $order
         * @param bool $descending
         * @param mixed $limit
         * @param string|null $cursor
         * @param string|null $name
         * @return \Iggy\StreamsPage
         */
        public function getStreamsPage(?\Iggy\PageOrder $order = null, bool $descending = false, mixed $limit = null, ?string $cursor = null, ?string $name = null): \Iggy\StreamsPage {}

        /**
         * Gets a topic by stream and topic id/name.
         *
         * Over TCP, QUIC and WebSocket, a topic with too many partitions for one reply throws
         * `ReplyTooLarge` (97), and the connection stays usable. `getPartitionsPage()` reads its
         * partitions page by page.
         *
         * @param mixed $stream_id
         * @param mixed $topic_id
         * @return \Iggy\TopicDetails|null
         */
        public function getTopic(mixed $stream_id, mixed $topic_id): ?\Iggy\TopicDetails {}

        /**
         * Reads all the topics the caller may read in a stream, in id order. A missing stream gives
         * an empty list. The list is read page by page, as in `getStreams()`.
         *
         * @param mixed $stream_id
         * @return array
         */
        public function getTopics(mixed $stream_id): array {}

        /**
         * Reads one page of the topics the caller may read in a stream. A missing stream, or one the
         * caller may read no topic of, gives an empty page without `next`. For a caller with a global
         * read grant, a page read with a cursor throws code 1009 instead, which HTTP reports as code
         * 20 (`ResourceNotFound`), because the stream was deleted during the walk. The other arguments are those of
         * `getStreamsPage()`.
         *
         * @param mixed $stream_id
         * @param \Iggy\PageOrder|null $order
         * @param bool $descending
         * @param mixed $limit
         * @param string|null $cursor
         * @param string|null $name
         * @return \Iggy\TopicsPage
         */
        public function getTopicsPage(mixed $stream_id, ?\Iggy\PageOrder $order = null, bool $descending = false, mixed $limit = null, ?string $cursor = null, ?string $name = null): \Iggy\TopicsPage {}

        /**
         * Gets a user with its permissions by id or username, or null when it does not exist. A
         * caller that may not read users can read only itself.
         *
         * @param mixed $user_id
         * @return \Iggy\UserInfoDetails|null
         */
        public function getUser(mixed $user_id): ?\Iggy\UserInfoDetails {}

        /**
         * Reads one page of the users, and `name` matches the username. The other arguments are
         * those of `getStreamsPage()`.
         *
         * @param \Iggy\PageOrder|null $order
         * @param bool $descending
         * @param mixed $limit
         * @param string|null $cursor
         * @param string|null $name
         * @return \Iggy\UsersPage
         */
        public function getUsersPage(?\Iggy\PageOrder $order = null, bool $descending = false, mixed $limit = null, ?string $cursor = null, ?string $name = null): \Iggy\UsersPage {}

        /**
         * Builds a reader of the partitions that a consumer group assigns to this member.
         *
         * The group must exist: the reader joins it, joins again after a session loss, and leaves
         * it in `close()`. HTTP cannot join a group, so it throws `FeatureUnavailable`. The other
         * arguments are those of `reader()`.
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param mixed $group
         * @param \Iggy\PollingStrategy|null $start
         * @param \Iggy\PollOptions|null $options
         * @param mixed $prefetch_bytes
         * @param mixed $prefetch_messages
         * @return \Iggy\PartitionReader
         */
        public function groupReader(mixed $stream, mixed $topic, mixed $group, ?\Iggy\PollingStrategy $start = null, ?\Iggy\PollOptions $options = null, mixed $prefetch_bytes = null, mixed $prefetch_messages = null): \Iggy\PartitionReader {}

        /**
         * Logs in the user with the given credentials and returns its identity.
         *
         * The password is marked `#[\SensitiveParameter]`, so exception traces never hold it.
         *
         * @param string $username
         * @param string $password
         * @return \Iggy\IdentityInfo
         */
        public function loginUser(string $username, string $password): \Iggy\IdentityInfo {}

        /**
         * Logs out the user and keeps the connection. Until the next `loginUser()`, requests that need
         * a user throw Unauthenticated (40).
         *
         * @return void
         */
        public function logoutUser(): void {}

        /**
         * Retry with the same request ID, expected revision and arguments.
         *
         * @param string $request_id
         * @param mixed $expected_revision
         * @param mixed $node_id
         * @return \Iggy\ClusterMutation
         */
        public function maintainClusterNode(string $request_id, mixed $expected_revision, mixed $node_id): \Iggy\ClusterMutation {}

        /**
         * Retry with the same request ID, expected revision and arguments.
         *
         * @param string $request_id
         * @param mixed $expected_revision
         * @param mixed $stream_id
         * @param mixed $topic_id
         * @param mixed $partition_id
         * @param array $target_nodes
         * @param mixed $primary_node
         * @return \Iggy\ClusterMutation
         */
        public function moveClusterPartition(string $request_id, mixed $expected_revision, mixed $stream_id, mixed $topic_id, mixed $partition_id, array $target_nodes, mixed $primary_node): \Iggy\ClusterMutation {}

        /**
         * Sends a ping request to the server.
         *
         * @return void
         */
        public function ping(): void {}

        /**
         * Polls messages from one partition of a topic, as the standalone consumer `consumer`.
         *
         * `PollingStrategy::next()` starts at the stored offset of `consumer`. `options` defaults to
         * `new PollOptions()`: up to 1000 messages and no wait. With `CommitPolicy::onRead()`,
         * the server stores the offset of the batch for `consumer`.
         *
         * To read on, pass `$polled->continuation()` as the next strategy. It keeps the partition
         * history of the batch, so a read after the partition was recreated fails with
         * `HistoryUnavailable` (87), and a read of another partition refuses it with `InvalidCommand`
         * (3).
         *
         * A fresh strategy uses the context of its route. It can fail once with
         * `HistoryUnavailable` (87) after another client deleted and recreated the partition. The
         * failed route is dropped, and the next call routes again.
         *
         * `consumer` polls as a standalone consumer, or as a member of the consumer group of that
         * id when `group` is true, which reads only the partitions assigned to it.
         *
         * Under `CommitPolicy::onRead()`, a lost reply throws `FetchProgressUncertain` (14010)
         * because the server may have stored the offset. Progress calls on that partition throw
         * `PartitionLaneBlocked` (14009) until a definitive late binary reply or
         * `abandonOperation()` releases the block. If the reply arrived first, abandonment throws
         * `OperationNotRetained` (14008).
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param int $partition_id
         * @param mixed $consumer
         * @param \Iggy\PollingStrategy $polling_strategy
         * @param \Iggy\PollOptions|null $options
         * @param bool|null $group
         * @return \Iggy\PolledMessages
         */
        public function pollMessages(mixed $stream, mixed $topic, int $partition_id, mixed $consumer, \Iggy\PollingStrategy $polling_strategy, ?\Iggy\PollOptions $options = null, ?bool $group = null): \Iggy\PolledMessages {}

        /**
         * Retry with the same request ID, expected revision and arguments.
         *
         * @param string $request_id
         * @param mixed $expected_revision
         * @param array $nodes
         * @param mixed $primary_node
         * @return \Iggy\ClusterMutation
         */
        public function promoteMetadataVoters(string $request_id, mixed $expected_revision, array $nodes, mixed $primary_node): \Iggy\ClusterMutation {}

        /**
         * Builds a reader of chosen partitions as a standalone consumer.
         *
         * `partitions` must not be empty. `start` is the start of a partition without a stored
         * offset, `PollingStrategy::next()` when null, and a continuation is refused. `options`
         * defaults to a wait of 5 seconds for up to 1000 messages per request: a reader that waits
         * 0 polls an idle topic in a busy loop. `prefetch_bytes`, 16 MiB when null, and
         * `prefetch_messages`, 16000 when null, set the requested budgets for requests in flight and
         * queued batches. Each effective budget holds at least 32 full batches so primary groups can
         * wait independently: 32 MiB and 32000 messages with the default options. Larger budgets
         * allow more queued batches.
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param mixed $consumer
         * @param array $partitions
         * @param \Iggy\PollingStrategy|null $start
         * @param \Iggy\PollOptions|null $options
         * @param mixed $prefetch_bytes
         * @param mixed $prefetch_messages
         * @return \Iggy\PartitionReader
         */
        public function reader(mixed $stream, mixed $topic, mixed $consumer, array $partitions, ?\Iggy\PollingStrategy $start = null, ?\Iggy\PollOptions $options = null, mixed $prefetch_bytes = null, mixed $prefetch_messages = null): \Iggy\PartitionReader {}

        /**
         * Retry with the same request ID, expected revision and arguments.
         *
         * @param string $request_id
         * @param mixed $expected_revision
         * @param array $node_ids
         * @return \Iggy\ClusterMutation
         */
        public function redistributeClusterNodes(string $request_id, mixed $expected_revision, array $node_ids): \Iggy\ClusterMutation {}

        /**
         * Retry with the same request ID, expected revision and arguments.
         *
         * @param string $request_id
         * @param mixed $expected_revision
         * @param mixed $node
         * @param mixed $primary_node
         * @return \Iggy\ClusterMutation
         */
        public function removeMetadataVoter(string $request_id, mixed $expected_revision, mixed $node, mixed $primary_node): \Iggy\ClusterMutation {}

        /**
         * Retry with the same request ID, expected revision and arguments.
         *
         * @param string $request_id
         * @param mixed $expected_revision
         * @param mixed $node_id
         * @param mixed $spare_node_id
         * @return \Iggy\ClusterMutation
         */
        public function replaceClusterNode(string $request_id, mixed $expected_revision, mixed $node_id, mixed $spare_node_id): \Iggy\ClusterMutation {}

        /**
         * Replays a retained operation. A committed rejection raises its original error and releases
         * its lane. An uncertain operation stays retained. HTTP does not support replay.
         *
         * A blocked fetch raises code 14010 without replay. A definitive late binary reply releases
         * the block. Otherwise `abandonOperation()` releases it without stopping the server request.
         * If the reply arrived first, abandonment throws `OperationNotRetained` (14008).
         *
         * Operation IDs use decimal strings to preserve the full unsigned 64-bit range.
         *
         * @param string $operation_id
         * @param mixed $timeout_micros
         * @return void
         */
        public function resolveOperation(string $operation_id, mixed $timeout_micros = null): void {}

        /**
         * Retires the geo origin of a datacenter that never returns.
         *
         * The cluster then follows nothing more of the origin: its shadow topics serve what they
         * hold until their retention removes it, and a client may delete them. Retiring an origin
         * that is retired already changes nothing. A datacenter that comes back needs another
         * origin name. Needs root or the global `manage_servers` permission.
         *
         * @param string $origin
         * @return void
         */
        public function retireGeoOrigin(string $origin): void {}

        /**
         * Sends a command code with a payload and returns the raw response bytes.
         * Session-control codes return an invalid-command exception.
         *
         * @param int $code
         * @param string $payload
         * @return string
         */
        public function sendBinaryRequest(int $code, string $payload): string {}

        /**
         * Sends a command code with a payload to the replica with the given id, as
         * cluster metadata names it, and returns the raw response bytes.
         * Replicated commands, polls, consumer-offset reads and session-control
         * codes return an invalid-command exception, and a replica that cluster
         * metadata does not name returns an invalid-identifier exception.
         *
         * @param int $code
         * @param string $payload
         * @param int $replica_id
         * @return string
         */
        public function sendBinaryRequestToReplica(int $code, string $payload, int $replica_id): string {}

        /**
         * Sends messages to a topic and returns the commit confirmations, one per
         * partition the batch landed in.
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param int $partition_id
         * @param array $messages
         * @return \Iggy\SendMessagesResponse
         */
        public function sendMessages(mixed $stream, mixed $topic, int $partition_id, array $messages): \Iggy\SendMessagesResponse {}

        /**
         * Starts the poll of `pollMessages()` in the background and returns at once, so the caller
         * can wait for its batch in steps with `PendingPoll::wait()` or cancel it with
         * `PendingPoll::cancel()`. Invalid arguments throw here, a failed poll throws from `wait()`.
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param int $partition_id
         * @param mixed $consumer
         * @param \Iggy\PollingStrategy $polling_strategy
         * @param \Iggy\PollOptions|null $options
         * @param bool|null $group
         * @return \Iggy\PendingPoll
         */
        public function startPollMessages(mixed $stream, mixed $topic, int $partition_id, mixed $consumer, \Iggy\PollingStrategy $polling_strategy, ?\Iggy\PollOptions $options = null, ?bool $group = null): \Iggy\PendingPoll {}

        /**
         * Stores `offset` on `partition_id` for a standalone consumer, or for a consumer group
         * when `group` is true, under the partition history of its route. After another client
         * deleted and created the partition again, it can throw `HistoryUnavailable` (87) once, and
         * the next call routes again. Prefer `storeConsumerPosition()` with a checkpoint.
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param mixed $consumer
         * @param int $partition_id
         * @param int $offset
         * @param bool|null $group
         * @return void
         */
        public function storeConsumerOffset(mixed $stream, mixed $topic, mixed $consumer, int $partition_id, int $offset, ?bool $group = null): void {}

        /**
         * Stores the offset of a checkpoint for a standalone consumer, or for a consumer group
         * when `group` is true, under the partition history that delivered the checkpoint, which
         * covers every earlier message of its partition.
         *
         * Throws `HistoryUnavailable` (87) after the partition was deleted and created again, and
         * `ConsumerGroupPartitionNotOwned` (5009) after its consumer group owner changed, instead of
         * storing the offset on the new partition.
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param mixed $consumer
         * @param \Iggy\Checkpoint $checkpoint
         * @param bool|null $group
         * @return void
         */
        public function storeConsumerPosition(mixed $stream, mixed $topic, mixed $consumer, \Iggy\Checkpoint $checkpoint, ?bool $group = null): void {}

        /**
         * Renames a stream.
         *
         * A null name keeps the current one. No stream option is resettable, so a non-empty
         * `reset` list, or an update that changes nothing, is refused before anything is sent.
         * `raw` and `raw_reset` reach keys this build does not know, and the server decides
         * whether each one may be set or reset. `raw` is marked `#[\SensitiveParameter]`,
         * because an unknown key may hold a secret. Renaming keeps the stream's id, key and
         * messages.
         *
         * @param mixed $stream
         * @param string|null $name
         * @param array $reset
         * @param array|null $raw
         * @param array|null $raw_reset
         * @return void
         */
        public function updateStream(mixed $stream, ?string $name = null, array $reset = [], ?array $raw = null, ?array $raw_reset = null): void {}

        /**
         * Renames a topic or changes its message expiry and size cap.
         *
         * Null arguments keep the stored values. `message_expiry_micros` and `max_topic_size`
         * take an int or a decimal string, 18446744073709551615 meaning never expire and
         * unlimited, and 0 is refused: list the key in `reset` to return it to the server
         * default. `raw` and `raw_reset` reach keys this build does not know, and the server
         * decides whether each one may be set or reset. `raw` is marked
         * `#[\SensitiveParameter]`, because an unknown key may hold a secret.
         *
         * `tiered_storage` set to true turns tiered storage on. The server refuses false, an update
         * never turns it off, and refuses true with `Feature is unavailable` until it tiers topics.
         * `local_retention_age_micros` and `local_retention_size` change how long and how much a
         * tiered topic keeps on local disk after upload, with the same int or decimal string values
         * and the same refusal of 0 as the expiry and the size cap.
         *
         * The six durations of a geo topic take the values `createTopic()` takes, 0 included. With
         * the mode, the local retention and the read cache settings, they are the only options an
         * update can change on a geo topic. A normal topic refuses them with `Invalid option value`,
         * and they cannot be reset: a `reset` case or a `raw_reset` name of one is refused with
         * `Option cannot be reset`.
         *
         * `read_cache_size` and `read_ahead` take the values `createTopic()` takes, 0 included, and
         * an update can change them on any topic. They cannot be reset either.
         *
         * `geo_mode` switches a geo topic between `geo` and `geo_tiered`, and the topic stays
         * `persisted`. The server refuses any other change of mode, and a mode on a normal topic,
         * with `Invalid option value`. A mode cannot be reset either.
         *
         * @param mixed $stream
         * @param mixed $topic
         * @param string|null $name
         * @param mixed $message_expiry_micros
         * @param mixed $max_topic_size
         * @param array $reset
         * @param array|null $raw
         * @param array|null $raw_reset
         * @param bool|null $tiered_storage
         * @param mixed $local_retention_age_micros
         * @param mixed $local_retention_size
         * @param mixed $fresh_upload_interval_micros
         * @param mixed $consumer_offset_upload_interval_micros
         * @param mixed $positions_publish_interval_micros
         * @param mixed $tombstone_grace_micros
         * @param mixed $positions_resume_timeout_micros
         * @param mixed $long_term_rewrite_max_interval_micros
         * @param mixed $read_cache_size
         * @param mixed $read_ahead
         * @param string|null $geo_mode
         * @return void
         */
        public function updateTopic(mixed $stream, mixed $topic, ?string $name = null, mixed $message_expiry_micros = null, mixed $max_topic_size = null, array $reset = [], ?array $raw = null, ?array $raw_reset = null, ?bool $tiered_storage = null, mixed $local_retention_age_micros = null, mixed $local_retention_size = null, mixed $fresh_upload_interval_micros = null, mixed $consumer_offset_upload_interval_micros = null, mixed $positions_publish_interval_micros = null, mixed $tombstone_grace_micros = null, mixed $positions_resume_timeout_micros = null, mixed $long_term_rewrite_max_interval_micros = null, mixed $read_cache_size = null, mixed $read_ahead = null, ?string $geo_mode = null): void {}

        /**
         * Renames a user or changes its status, `active` or `inactive`. An inactive user cannot sign
         * in, and its sessions end.
         *
         * Null arguments keep the stored values, and an update that changes nothing is refused
         * before anything is sent. `raw` and `raw_reset` reach keys this build does not know, and the
         * server decides whether each one may be set or reset. `raw` is marked
         * `#[\SensitiveParameter]`, because an unknown key may hold a secret.
         *
         * @param mixed $user_id
         * @param string|null $username
         * @param string|null $status
         * @param array|null $raw
         * @param array|null $raw_reset
         * @return void
         */
        public function updateUser(mixed $user_id, ?string $username = null, ?string $status = null, ?array $raw = null, ?array $raw_reset = null): void {}
    }

    class ClusterActivationBlocker {
        public readonly string $configuration_epoch;

        public readonly string $incarnation;

        public readonly string $namespace;

        public readonly int $node_id;

        public readonly string $reason;

        public readonly string $storage_incarnation;

        public function __construct() {}
    }

    class ClusterActivationStatus {
        public readonly ?\Iggy\ClusterActivationBlocker $blocker;

        public readonly string $groups_crossed;

        public readonly string $groups_total;

        public readonly string $remaining_bytes;

        public readonly string $remaining_entries;

        public readonly string $reserved_bytes;

        public readonly string $reserved_entries;

        public readonly int $source_level;

        public readonly int $target_level;

        public readonly string $used_bytes;

        public readonly string $used_entries;

        public function __construct() {}
    }

    class ClusterGroupActivation {
        public readonly string $barrier_op;

        public readonly bool $crossed;

        public function __construct() {}
    }

    class ClusterGroupMovement {
        public readonly string $confirm_op;

        public readonly string $cut_op;

        public readonly array $missing_nodes;

        public readonly string $operation_id;

        public readonly string $phase;

        public readonly ?int $primary_node;

        public readonly array $released_nodes;

        public readonly ?\Iggy\ClusterStoreBlocker $store_blocker;

        public readonly string $target_epoch;

        public readonly array $target_nodes;

        public readonly int $witnesses_needed;

        public readonly array $witnesses_present;

        public function __construct() {}
    }

    class ClusterGroupPage {
        public readonly array $items;

        public readonly ?string $next;

        public function __construct() {}
    }

    class ClusterGroupProgress {
        public readonly ?\Iggy\ClusterGroupActivation $activation;

        public readonly string $age;

        public readonly string $commit;

        public readonly string $created_revision;

        public readonly ?\Iggy\ClusterGroupMovement $movement;

        public readonly string $namespace;

        public readonly bool $stale;

        public readonly int $view;

        public function __construct() {}
    }

    /**
     * What tells one cluster apart from every other one, as the node that the client asked
     * reports it.
     */
    class ClusterIdentity {
        /**
         * The id of the cluster as 32 lowercase hex characters, the one value that two clusters
         * with the same names cannot share. Null until the first metadata operation of the cluster
         * committed.
         *
         * @var string|null
         */
        public readonly ?string $cluster_uid;

        /**
         * The `geo.origin` of the node, such as `dc-a`. Null when the node sets none.
         *
         * @var string|null
         */
        public readonly ?string $geo_origin;

        /**
         * The `cluster.name` of the node.
         *
         * @var string
         */
        public readonly string $name;

        public function __construct() {}
    }

    class ClusterMember {
        public readonly string $committed_role;

        public readonly \Iggy\ClusterNodeEndpoint $endpoint;

        public readonly string $intent;

        public readonly int $node_id;

        public readonly \Iggy\MemberObservation $observation;

        public readonly ?string $rack;

        public readonly string $storage_incarnation;

        public function __construct() {}
    }

    class ClusterMemberPage {
        public readonly array $items;

        public readonly ?string $next;

        public function __construct() {}
    }

    class ClusterMembers {
        public readonly ?string $active_operation;

        public readonly string $cluster_id;

        public readonly \Iggy\ClusterMemberPage $members;

        public readonly \Iggy\ClusterObservation $observation;

        public readonly string $revision;

        public function __construct() {}
    }

    /**
     * The nodes of a cluster, as the node that the client asked sees them.
     */
    class ClusterMetadata {
        public readonly string $name;

        /**
         * One `Iggy\ClusterNode` per node.
         *
         * The nodes are rebuilt on each getter call, so cache the array in PHP if you read it more
         * than once.
         *
         * @var array
         */
        public readonly array $nodes;

        public function __construct() {}
    }

    class ClusterMetadataTransition {
        public readonly string $confirm_op;

        public readonly string $cut_op;

        public readonly string $phase;

        public readonly int $primary_node;

        public readonly array $source_voters;

        public readonly array $staged_nodes;

        public readonly string $target_epoch;

        public readonly array $target_voters;

        public function __construct() {}
    }

    class ClusterMutation {
        public readonly bool $existing;

        public readonly int $node_id;

        public readonly string $operation_id;

        public readonly string $revision;

        public function __construct() {}
    }

    /**
     * One node of a `ClusterMetadata`.
     */
    class ClusterNode {
        public readonly \Iggy\TransportEndpoints $endpoints;

        /**
         * The address that the node advertises to this client.
         *
         * @var string
         */
        public readonly string $ip;

        public readonly string $name;

        /**
         * The id that `Client::sendBinaryRequestToReplica()` takes. The position of the node in
         * the list is not an id.
         *
         * @var int
         */
        public readonly int $replica_id;

        /**
         * `leader` for the metadata leader, or `follower`.
         *
         * @var string
         */
        public readonly string $role;

        /**
         * `healthy`, `starting`, `stopping`, `unreachable`, `maintenance` or `unknown`.
         *
         * @var string
         */
        public readonly string $status;

        public function __construct() {}
    }

    class ClusterNodeEndpoint {
        public readonly int $http;

        public readonly string $ip;

        public readonly string $name;

        public readonly int $quic;

        public readonly int $replica;

        public readonly int $tcp;

        public readonly int $websocket;

        public function __construct() {}
    }

    class ClusterNodeStop {
        public readonly ?string $decided_op;

        public readonly ?string $incarnation;

        public readonly string $kind;

        public readonly int $node_id;

        public readonly ?int $primaries;

        public readonly ?string $revision;

        public readonly ?bool $safe;

        public function __construct() {}
    }

    class ClusterObservation {
        public readonly string $configuration_epoch;

        public readonly int $metadata_view;

        public readonly int $observer;

        public readonly string $observer_role;

        public readonly string $served_at;

        public function __construct() {}
    }

    class ClusterOperation {
        public readonly ?\Iggy\ClusterActivationStatus $activation;

        public readonly string $blocker;

        public readonly string $bound_incarnation;

        public readonly string $created_at;

        public readonly string $expires_at;

        public readonly \Iggy\ClusterGroupPage $groups;

        public readonly string $kind;

        public readonly ?\Iggy\ClusterMetadataTransition $metadata;

        public readonly int $node_id;

        public readonly \Iggy\ClusterObservation $observation;

        public readonly string $operation_id;

        public readonly ?\Iggy\ClusterPlacementStatus $placement;

        public readonly string $request_id;

        public readonly string $revision;

        public readonly string $state;

        public readonly string $updated_op;

        public function __construct() {}
    }

    class ClusterPlacementStatus {
        public readonly array $awaiting_voters;

        public readonly ?string $blocked_group;

        public readonly ?int $blocked_node;

        public readonly bool $cancellable;

        public readonly array $choices;

        public readonly string $groups_remaining;

        public readonly string $last_progress_op;

        public readonly string $moves_abandoned;

        public readonly string $moves_completed;

        public readonly int $moves_in_flight;

        public readonly string $moves_started;

        public readonly string $operation_revision;

        public readonly string $phase;

        public readonly ?\Iggy\ClusterNodeStop $stop;

        public readonly array $subject_nodes;

        public function __construct() {}
    }

    class ClusterStoreBlocker {
        public readonly int $node;

        public readonly string $reason;

        public readonly ?string $start_offset;

        public function __construct() {}
    }

    /**
     * When a message counts for `CommitPolicy::auto()`.
     */
    enum CommitAfter: string {
    /**
     * When the application asks for the next message or batch, returns from its callback, or
     * closes the reader. A callback that throws leaves its message uncounted.
     */
      case Processing = 'processing';
    /**
     * When the message or the batch is handed over.
     */
      case Delivery = 'delivery';
    /**
     * Only when the application calls `mark()` with its checkpoint.
     */
      case Marked = 'marked';
    }

    /**
     * The event on which `CommitPolicy::auto()` also stores.
     */
    class CommitEvery {
        public function __construct() {}

        /**
         * The last message of each batch.
         *
         * @return \Iggy\CommitEvery
         */
        public static function batch(): \Iggy\CommitEvery {}

        /**
         * Each counted message, or each counted batch of a reader.
         *
         * @return \Iggy\CommitEvery
         */
        public static function message(): \Iggy\CommitEvery {}

        /**
         * `count` counted messages of a partition since its last store. Throws for zero.
         *
         * @param int $count
         * @return \Iggy\CommitEvery
         */
        public static function messages(int $count): \Iggy\CommitEvery {}
    }

    /**
     * When the offsets of the messages that a read returns are stored.
     */
    class CommitPolicy {
        /**
         * `manual`, `on_read` or `auto`.
         *
         * @var string
         */
        public readonly string $kind;

        public function __construct() {}

        /**
         * A reader or a consumer stores the latest counted position, at least once with
         * `CommitAfter::Processing`. `pollMessages()` refuses it with `InvalidConfiguration` (2).
         *
         * @param \Iggy\AutoCommit $auto
         * @return \Iggy\CommitPolicy
         */
        public static function auto(\Iggy\AutoCommit $auto): \Iggy\CommitPolicy {}

        /**
         * Nothing is stored. The application commits checkpoints. The default.
         *
         * @return \Iggy\CommitPolicy
         */
        public static function manual(): \Iggy\CommitPolicy {}

        /**
         * The server stores the offset of the last message of each read as part of the read, in one
         * round trip. While the primary stays up a message is delivered at most once. A failover
         * before the store replicates can deliver the last batch again.
         *
         * @return \Iggy\CommitPolicy
         */
        public static function onRead(): \Iggy\CommitPolicy {}
    }

    /**
     * The transport of a client and the server that it talks to, when the call was made.
     */
    class ConnectionInfo {
        /**
         * `tcp`, `quic`, `http` or `ws`.
         *
         * @var string
         */
        public readonly string $protocol;

        /**
         * The address of the metadata leader once the client knows it, and the configured address
         * before that. Over HTTP, it is the API URL.
         *
         * @var string
         */
        public readonly string $server_address;

        public function __construct() {}
    }

    /**
     * A PHP class representing the Iggy consumer.
     */
    class Consumer {
        public function __construct() {}

        /**
         * Stores the offset of a checkpoint that this consumer delivered, which covers every
         * earlier message of its partition.
         *
         * Pass $`message->checkpoint()` to commit a message after later polls or a rebalance. A
         * checkpoint of an older generation of its partition, after `seek()` or a new assignment, or
         * at or below the last commit of its generation, stores nothing. One from a deleted or
         * recreated partition fails with `HistoryUnavailable` (87). If the consumer group owner
         * changes while the partition stays assigned, the consumer checks the server's stored offset
         * against its starting position, confirmed progress, and writes or reads that may have
         * committed. If the offset is consistent, it retries under the installed owner; otherwise,
         * conflicting progress ends the assignment and fails with `ConsumerGroupPartitionNotOwned`
         * (5009). A checkpoint that this consumer did not
         * deliver, and every commit under `CommitPolicy::onRead()`, fail with `InvalidCommand` (3).
         * The call ends at a deadline 10 s after its start, as `PartitionReader::commit()` does.
         *
         * @param \Iggy\Checkpoint $checkpoint
         * @return void
         */
        public function commit(\Iggy\Checkpoint $checkpoint): void {}

        /**
         * Consumes messages with a PHP callback, and returns how many it consumed.
         *
         * The callback is called as callback(ReceiveMessage $message). A finite limit is required.
         * The run ends after `limit` messages, after `shutdown()`, or with an exception.
         *
         * Under `CommitPolicy::auto()`, a message counts before its callback with
         * `CommitAfter::Delivery`, and after its callback returns with `CommitAfter::Processing`. An
         * exception of the callback ends the run, and `consumeMessages()` throws it. Its message
         * stays uncounted under `CommitAfter::Processing`. Continuing on the same consumer can commit past it. To replay it, seek to its offset or start a new consumer with `Next` in the same group before any later commit.
         *
         * The consumer retries temporary read failures. An error that ends the run throws
         * `Iggy\Exception\ReadException`. `HistoryUnavailable` (87) or six consecutive refusals such
         * as `Unauthorized` (41) or a missing partition stop the partition until `seek()`. A blocked
         * lane, a shut down client or a failure to reconnect without the caller also ends the run.
         *
         * Under `CommitPolicy::onRead()`, if `revoked` is true or `lost` gives a range, call
         * `consumeMessages()` again without abandoning or seeking. For a blocked partition, call `resolveOperation()` first to settle a retained offset store or delete. A committing poll reports `FetchProgressUncertain` or, over HTTP, `FeatureUnavailable`. Call `abandonOperation()` for that poll. Abandoning an unresolved write discards its outcome. Resume a stopped partition with `seek()` even if a late binary reply freed it and abandonment reports `not_retained`.
         *
         * With `idle_timeout_micros`, a run that gets no message for that long ends and returns
         * the count of the messages it consumed, so a single-threaded worker regains control on an
         * idle topic. Null waits without a limit.
         *
         * The callback can call `commit()`, `mark()`, `storeOffset()`, `deleteOffset()` and the getters. `seek()`,
         * `shutdown()`, `iterMessages()` and `consumeMessages()` throw in the callback, because the run
         * holds the consumer.
         *
         * @param callable $callback
         * @param int $limit
         * @param mixed $idle_timeout_micros
         * @return int
         */
        public function consumeMessages(callable $callback, int $limit, mixed $idle_timeout_micros = null): int {}

        /**
         * Deletes the stored offset for the provided partition id.
         *
         * If `partition_id` is null, at least one message must have been polled first.
         *
         * The delete uses the context of its route. It can fail once with `HistoryUnavailable`
         * (87), or `ConsumerGroupPartitionNotOwned` (5009), after another client deleted and
         * recreated the partition. The failed route is dropped, and the next call routes again.
         * The call ends at a deadline 10 s after its start, as `commit()` does.
         *
         * @param int|null $partition_id
         * @return void
         */
        public function deleteOffset(?int $partition_id = null): void {}

        /**
         * Get the last consumed offset or null if no offset has been consumed yet.
         *
         * @param int $partition_id
         * @return int|null
         */
        public function getLastConsumedOffset(int $partition_id): ?int {}

        /**
         * Get the last stored offset or null if no offset has been stored yet.
         *
         * @param int $partition_id
         * @return int|null
         */
        public function getLastStoredOffset(int $partition_id): ?int {}

        /**
         * Returns an iterator over messages for use with foreach.
         *
         * All iterators of one consumer share a stream. `valid()` checks availability without
         * delivery. `current()` takes the message. Neither `next()` nor `rewind()` reads ahead.
         * Taking a message through another iterator counts the previous message under
         * `CommitAfter::Processing`. A nested `consumeMessages()` counts its own successful
         * callbacks. A later commit in the same partition can cover the outer message.
         *
         * With `idle_timeout_micros`, the iteration ends when no message arrives for that long,
         * and a later foreach over the same iterator reads on. Null waits without a limit.
         *
         * Under `CommitPolicy::auto()`, a message counts when the iterator yields it with
         * `CommitAfter::Delivery`, and when the iterator moves past it with `CommitAfter::Processing`. A
         * failed read throws Iggy\Exception\ReadException. The consumer stays usable and retries by
         * itself. `HistoryUnavailable` (87) and six refusals in a row that a retry does not change,
         * such as Unauthorized (41), stop their partition until `seek()`.
         *
         * @param mixed $idle_timeout_micros
         * @return \Iggy\MessageIterator
         */
        public function iterMessages(mixed $idle_timeout_micros = null): \Iggy\MessageIterator {}

        /**
         * Counts a checkpoint that this consumer delivered under `CommitPolicy::auto()` and stores
         * nothing now: the policy stores the latest counted position of its partition. With
         * `CommitAfter::Marked` only marks count. It works also in a `consumeMessages()` callback.
         * Without `CommitPolicy::auto()`, and for a checkpoint that this consumer did not deliver,
         * it throws `InvalidCommand` (3).
         *
         * @param \Iggy\Checkpoint $checkpoint
         * @return void
         */
        public function mark(\Iggy\Checkpoint $checkpoint): void {}

        /**
         * Gets the name of the consumer group.
         *
         * @return string
         */
        public function name(): string {}

        /**
         * Gets the current partition id or 0 if no messages have been polled yet.
         *
         * @return int
         */
        public function partitionId(): int {}

        /**
         * Sets the next read position of a partition and drops the rest of its current batch. Under
         * `CommitPolicy::onRead()`, a seek to an offset above 0 first stores the offset before it, so
         * a restart resumes at the new position. A seek to offset 0 or `PollingStrategy::first()`
         * deletes the stored offset, and a seek to a timestamp stores the offset before the first
         * message at the timestamp, if there is one. A failed read, lookup, store or delete fails
         * the seek with its exception and moves nothing. Every other seek stores nothing. The call
         * ends at a deadline 10 s after its start, as `commit()` does.
         *
         * It also resumes a partition that stopped, for example after `HistoryUnavailable` (87), or
         * after a message that does not decode: seek to the `skip` of its `ReadException`. A
         * partition that the consumer does not read, and a continuation of another partition, fail
         * with `InvalidCommand` (3). A partition that left its group assignment or whose stored
         * offset another member advanced fails with `ConsumerGroupPartitionNotOwned` (5009; VSR
         * client ID `0` means a local ownership check). Under `CommitPolicy::onRead()`, a lost read
         * that cannot be separated from a retention trim after an owner change fails with
         * `FetchProgressUncertain` (14010), and a read of the partition with an unknown outcome
         * fails with `PartitionLaneBlocked` (14009). Resolve any offset write with `resolveOperation()` first. Use `abandonOperation()` for an unresolved poll.
         *
         * @param int $partition_id
         * @param \Iggy\PollingStrategy $start
         * @return void
         */
        public function seek(int $partition_id, \Iggy\PollingStrategy $start): void {}

        /**
         * Stops the consumer after its queued offset stores.
         *
         * Under `CommitPolicy::auto()`, it stores the latest counted position of each partition. With
         * `CommitPolicy::onRead()`, it moves the offset of each
         * partition back to the last delivered message, so the next run reads the prefetched
         * messages again. A group member then leaves its group. Afterwards `consumeMessages()`
         * returns at once and `iterMessages()` ends. A second call does nothing.
         *
         * When the last reference to the consumer and its iterators disappears without shutdown,
         * cleanup makes a best-effort attempt to flush already counted automatic offsets and leave
         * the group within two seconds. It skips unfinished work and does not rewind `onRead()`
         * prefetches. A failed leave can keep the member in the group until its session ends.
         *
         * `shutdown()` throws if an automatic offset store fails or times out during the drain. With
         * `onRead()`, it throws the first rewind failure or `FetchProgressUncertain` (14010) when a
         * lost read cannot be separated from a retention trim after an owner change. If a partition
         * remains blocked, it throws `PartitionLaneBlocked` (14009). Resolve an offset write with `resolveOperation()` or release a committing poll with `abandonOperation()` before starting a new consumer.
         *
         * @return void
         */
        public function shutdown(): void {}

        /**
         * Stores the provided offset for the provided partition id.
         *
         * If `partition_id` is null, at least one message must have been polled first.
         *
         * It always sends, also an offset below the stored one. The offset is committed under the
         * partition context of the latest message consumed from that partition. After the
         * partition was recreated or changed owner, that context can be newer than the message's,
         * and the offset then lands on the newer partition. Use commit($message->checkpoint()) to
         * commit under the context that delivered the message.
         *
         * When nothing was consumed from that partition, the store uses the context of its route
         * and can fail once with `HistoryUnavailable` (87), or `ConsumerGroupPartitionNotOwned`
         * (5009), after another client deleted and recreated the partition. The failed route is
         * dropped, and the next call routes again.
         *
         * The call ends at a deadline 10 s after its start, as `commit()` does.
         *
         * @param int $offset
         * @param int|null $partition_id
         * @return void
         */
        public function storeOffset(int $offset, ?int $partition_id = null): void {}

        /**
         * Gets the stream identifier this consumer is configured for.
         *
         * @return string
         */
        public function stream(): string {}

        /**
         * Gets the topic identifier this consumer is configured for.
         *
         * @return string
         */
        public function topic(): string {}
    }

    /**
     * One consumer group of a `ConsumerGroupsPage`.
     */
    class ConsumerGroup {
        public readonly int $id;

        public readonly int $members_count;

        public readonly string $name;

        public readonly int $partitions_count;

        public function __construct() {}
    }

    /**
     * A consumer group with its members.
     */
    class ConsumerGroupDetails {
        public readonly int $id;

        /**
         * One `Iggy\ConsumerGroupMember` per member.
         *
         * The members are rebuilt on each getter call, so cache the array in PHP if you read it
         * more than once.
         *
         * @var array
         */
        public readonly array $members;

        public readonly int $members_count;

        public readonly string $name;

        public readonly int $partitions_count;

        public function __construct() {}
    }

    /**
     * One member of a `ConsumerGroupDetails`.
     */
    class ConsumerGroupMember {
        public readonly int $id;

        /**
         * The ids of the partitions that the member reads.
         *
         * @var array
         */
        public readonly array $partitions;

        public readonly int $partitions_count;

        public function __construct() {}
    }

    /**
     * One page of the consumer groups of a topic, as `Client::getConsumerGroupsPage()` returns it.
     */
    class ConsumerGroupsPage {
        /**
         * The consumer groups of the page, each an `Iggy\ConsumerGroup`.
         *
         * The items are rebuilt on each getter call, so cache the array in PHP if you read it
         * more than once.
         *
         * @var array
         */
        public readonly array $items;

        /**
         * The `cursor` of the next page of the same query, null on the last page. A page can be
         * empty and still have one.
         *
         * @var string|null
         */
        public readonly ?string $next;

        public function __construct() {}
    }

    /**
     * The offset that a consumer stored on a partition.
     */
    class ConsumerOffsetInfo {
        /**
         * The offset of the last message of the partition when the offset was read.
         *
         * @var int
         */
        public readonly int $current_offset;

        /**
         * The partition of the offset.
         *
         * @var int
         */
        public readonly int $partition_id;

        /**
         * The stored offset.
         *
         * @var int
         */
        public readonly int $stored_offset;

        public function __construct() {}
    }

    enum Durability: string {
      case Replicated = 'replicated';
      case Persisted = 'persisted';
    }

    /**
     * Reads a geo topic and its shadow topics as one consumer, through one consumer group name.
     * `Client::geoConsumerGroup()` builds one.
     *
     * Each topic is a separate log with its own group of that name, its own offsets and its own
     * partition assignment. Order holds within one origin and partition only. The consumer starts
     * reading a shadow topic that appears and stops reading one that is gone while the application
     * iterates. Call `shutdown()` before destroying it.
     */
    class GeoConsumer {
        public function __construct() {}

        /**
         * Stores the offset of a checkpoint in the topic that handed it over, as
         * `Consumer::commit()` does. A checkpoint that no topic of this consumer handed over, also
         * one of a shadow topic that is gone, fails with `InvalidCommand` (3).
         *
         * @param \Iggy\Checkpoint $checkpoint
         * @return void
         */
        public function commit(\Iggy\Checkpoint $checkpoint): void {}

        /**
         * Returns an iterator over the messages of every topic for use with foreach.
         *
         * Iterators share the stream. `valid()` checks availability without delivery. Taking a
         * message through another iterator counts the previous one under `CommitAfter::Processing`.
         * `idle_timeout_micros` and the count of a message under `CommitPolicy::auto()` are those of
         * `Consumer::iterMessages()`. An error of one topic, or of the search for shadow topics,
         * throws Iggy\Exception\GeoReadException. The consumer stays usable after it, and a later
         * foreach over the same iterator reads on.
         *
         * @param mixed $idle_timeout_micros
         * @return \Iggy\GeoMessageIterator
         */
        public function iterMessages(mixed $idle_timeout_micros = null): \Iggy\GeoMessageIterator {}

        /**
         * Counts a checkpoint under `CommitPolicy::auto()` in the topic that handed it over, as
         * `Consumer::mark()` does.
         *
         * @param \Iggy\Checkpoint $checkpoint
         * @return void
         */
        public function mark(\Iggy\Checkpoint $checkpoint): void {}

        /**
         * Gets the name of the consumer group.
         *
         * @return string
         */
        public function name(): string {}

        /**
         * Sets the next read position of a partition in the topic of `origin`, as
         * `Consumer::seek()` does. Take `origin` from the `GeoReadException` that stopped the
         * partition. It fails with `InvalidCommand` (3) when the consumer reads no topic of
         * `origin`, and with `InvalidConfiguration` (2) after `shutdown()`.
         *
         * @param \Iggy\GeoOrigin $origin
         * @param int $partition_id
         * @param \Iggy\PollingStrategy $start
         * @return void
         */
        public function seek(\Iggy\GeoOrigin $origin, int $partition_id, \Iggy\PollingStrategy $start): void {}

        /**
         * Shuts down the consumer of each topic, as `Consumer::shutdown()` does: each one stores
         * what its commit policy says and leaves its group. Every topic shuts down whatever the
         * others return, and the first error is thrown. A second call does nothing.
         *
         * @return void
         */
        public function shutdown(): void {}

        /**
         * Gets the identifier of the stream of the topic in this cluster.
         *
         * @return string
         */
        public function stream(): string {}

        /**
         * Gets the identifier of the topic in this cluster.
         *
         * @return string
         */
        public function topic(): string {}
    }

    class GeoMessageIterator implements \Iterator {
        public function __construct() {}

        /**
         * @return \Iggy\GeoReceivedMessage|null
         */
        public function current(): ?\Iggy\GeoReceivedMessage {}

        /**
         * @return int
         */
        public function key(): int {}

        /**
         * @return void
         */
        public function next(): void {}

        /**
         * Starts a loop on the next unread message, moving past a message only if `current()`
         * already handed it out, as a stream has no earlier messages to go back to.
         *
         * @return void
         */
        public function rewind(): void {}

        /**
         * @return bool
         */
        public function valid(): bool {}
    }

    /**
     * Where a message of a `GeoConsumer` was written: the topic in this cluster, or the shadow
     * topic that serves the log of another datacenter.
     */
    class GeoOrigin {
        /**
         * Whether the message comes from the topic in this cluster.
         *
         * @var bool
         */
        public readonly bool $is_local;

        /**
         * Whether the message comes from a shadow topic.
         *
         * @var bool
         */
        public readonly bool $is_shadow;

        /**
         * The origin of the datacenter that wrote the message: the `shadow_origin` of its shadow
         * stream. Null for the topic in this cluster.
         *
         * @var string|null
         */
        public readonly ?string $name;

        public function __construct() {}
    }

    /**
     * A message that a `GeoConsumer` handed over, with the origin of the message.
     */
    class GeoReceivedMessage {
        /**
         * The message itself. Its offset and its partition are those of the topic of its origin.
         *
         * @var \Iggy\ReceiveMessage
         */
        public readonly \Iggy\ReceiveMessage $message;

        /**
         * Where the message was written. Order holds within one origin and partition.
         *
         * @var \Iggy\GeoOrigin
         */
        public readonly \Iggy\GeoOrigin $origin;

        public function __construct() {}

        /**
         * The position after this message, for `GeoConsumer::commit()`.
         *
         * @return \Iggy\Checkpoint
         */
        public function checkpoint(): \Iggy\Checkpoint {}
    }

    /**
     * The topics of a geo topic that a `GeoConsumer` reads.
     */
    enum GeoSources: string {
    /**
     * The topic in this cluster and each of its shadow topics.
     */
      case Both = 'both';
    /**
     * Only the topic in this cluster: the messages written in this datacenter.
     */
      case LocalOnly = 'local_only';
    /**
     * Only the shadow topics: the messages written in the other datacenters.
     */
      case ShadowsOnly = 'shadows_only';
    }

    /**
     * The user that `Client::loginUser()` signed in.
     */
    class IdentityInfo {
        public readonly int $user_id;

        public function __construct() {}
    }

    class JoinGrantSecret {
        public function __construct() {}

        /**
         * @return string
         */
        public function __toString(): string {}

        /**
         * @return string
         */
        public function exposeHex(): string {}
    }

    class MemberObservation {
        public readonly ?string $answer_age;

        public readonly string $reachability;

        public readonly bool $ready;

        public function __construct() {}
    }

    class MessageIterator implements \Iterator {
        public function __construct() {}

        /**
         * @return \Iggy\ReceiveMessage|null
         */
        public function current(): ?\Iggy\ReceiveMessage {}

        /**
         * @return int
         */
        public function key(): int {}

        /**
         * @return void
         */
        public function next(): void {}

        /**
         * Starts a loop on the next unread message, moving past a message only if `current()`
         * already handed it out, as a stream has no earlier messages to go back to.
         *
         * @return void
         */
        public function rewind(): void {}

        /**
         * @return bool
         */
        public function valid(): bool {}
    }

    /**
     * Position of the last change record a reader consumed or scanned. Send it back in
     * `MetadataChangeStart::after()` to read the records after it.
     *
     * Casting it to string gives its `mc1_` text, which `parse()` reads back.
     */
    class MetadataChangeCursor {
        /**
         * Prepare checksum of `op` as a decimal string.
         *
         * @var string
         */
        public readonly string $checksum;

        /**
         * Prepare checksum of op 1 as a decimal string, which names the history the cursor
         * belongs to.
         *
         * @var string
         */
        public readonly string $log_id;

        /**
         * The operation of the last record, 0 before the first record.
         *
         * @var mixed
         */
        public readonly mixed $op;

        /**
         * Position of the record within `op`.
         *
         * @var int
         */
        public readonly int $ordinal;

        /**
         * Builds a cursor from its fields: 128-bit values as decimal strings, `op` as an int or
         * a decimal string.
         *
         * @param string $log_id
         * @param mixed $op
         * @param string $checksum
         * @param int $ordinal
         */
        public function __construct(string $log_id, mixed $op, string $checksum, int $ordinal) {}

        /**
         * @return string
         */
        public function __toString(): string {}

        /**
         * Reads a cursor from its `mc1_` text. Anything else throws `Invalid command` (code 3).
         *
         * @param string $text
         * @return \Iggy\MetadataChangeCursor
         */
        public static function parse(string $text): \Iggy\MetadataChangeCursor {}
    }

    /**
     * Family of change records and the unit of filtering. Values are the HTTP API names.
     */
    enum MetadataChangeGroup: string {
      case Streams = 'streams';
      case Topics = 'topics';
      case Partitions = 'partitions';
      case ConsumerGroups = 'consumer_groups';
      case ConsumerGroupMembers = 'consumer_group_members';
      case Users = 'users';
      case PersonalAccessTokens = 'personal_access_tokens';
      case Sessions = 'sessions';
    }

    /**
     * Kind of a change record. Values are the HTTP API names.
     */
    enum MetadataChangeKind: string {
      case StreamCreated = 'stream_created';
      case StreamUpdated = 'stream_updated';
      case StreamDeleted = 'stream_deleted';
      case TopicCreated = 'topic_created';
      case TopicUpdated = 'topic_updated';
      case TopicDeleted = 'topic_deleted';
      case PartitionsChanged = 'partitions_changed';
      case ConsumerGroupCreated = 'consumer_group_created';
      case ConsumerGroupDeleted = 'consumer_group_deleted';
      case ConsumerGroupMemberJoined = 'consumer_group_member_joined';
      case ConsumerGroupMemberLeft = 'consumer_group_member_left';
      case ConsumerGroupPartitionHandedOver = 'consumer_group_partition_handed_over';
      case UserCreated = 'user_created';
      case UserUpdated = 'user_updated';
      case UserDeleted = 'user_deleted';
      case UserPasswordChanged = 'user_password_changed';
      case UserPermissionsUpdated = 'user_permissions_updated';
      case PersonalAccessTokenCreated = 'personal_access_token_created';
      case PersonalAccessTokenDeleted = 'personal_access_token_deleted';
      case SessionRegistered = 'session_registered';
      case SessionClosed = 'session_closed';
    }

    /**
     * Whether a page carries change records or current state items.
     */
    enum MetadataChangePhase: string {
      case Changes = 'changes';
      case Current = 'current';
    }

    /**
     * One change record: the committed operation that produced it, its position within that
     * operation and the typed body of what is true after it.
     */
    class MetadataChangeRecord {
        /**
         * The acting user, null for server actions.
         *
         * @var int|null
         */
        public readonly ?int $actor_user_id;

        /**
         * The typed body `kind` names, for example a `MetadataStreamChange` for
         * `StreamCreated` and `StreamUpdated`, or a `MetadataUnknownChange`.
         *
         * @var mixed
         */
        public readonly mixed $change;

        /**
         * Prepare checksum of `op` as a decimal string.
         *
         * @var string
         */
        public readonly string $checksum;

        /**
         * The group, null for a record this build does not know.
         *
         * @var \Iggy\MetadataChangeGroup|null
         */
        public readonly ?\Iggy\MetadataChangeGroup $group;

        /**
         * The kind, null for a record this build does not know.
         *
         * @var \Iggy\MetadataChangeKind|null
         */
        public readonly ?\Iggy\MetadataChangeKind $kind;

        /**
         * The metadata operation that produced the record.
         *
         * @var mixed
         */
        public readonly mixed $op;

        /**
         * Position of the record within `op`.
         *
         * @var int
         */
        public readonly int $ordinal;

        /**
         * Prepare timestamp of `op` in microseconds.
         *
         * @var mixed
         */
        public readonly mixed $timestamp;

        public function __construct() {}
    }

    /**
     * Where `Client::getMetadataChanges()` starts reading.
     */
    class MetadataChangeStart {
        public function __construct() {}

        /**
         * The records after `cursor`.
         *
         * @param \Iggy\MetadataChangeCursor $cursor
         * @return \Iggy\MetadataChangeStart
         */
        public static function after(\Iggy\MetadataChangeCursor $cursor): \Iggy\MetadataChangeStart {}

        /**
         * Current state pages: null starts a scan, a token continues it.
         *
         * @param \Iggy\MetadataCurrentPageToken|null $page_token
         * @return \Iggy\MetadataChangeStart
         */
        public static function current(?\Iggy\MetadataCurrentPageToken $page_token = null): \Iggy\MetadataChangeStart {}

        /**
         * The oldest operation the requested groups still hold completely.
         *
         * @return \Iggy\MetadataChangeStart
         */
        public static function earliest(): \Iggy\MetadataChangeStart {}

        /**
         * No records, only a cursor at the newest retained record.
         *
         * @return \Iggy\MetadataChangeStart
         */
        public static function latest(): \Iggy\MetadataChangeStart {}
    }

    /**
     * Outcome of a change log query.
     *
     * `Ok`: apply the records and keep `next`. `Behind`: the node has not applied the position
     * yet, ask again later or ask another node. `Expired` and `Reset`: rebuild from current state.
     */
    enum MetadataChangeStatus: string {
      case Ok = 'ok';
      case Behind = 'behind';
      case Expired = 'expired';
      case Reset = 'reset';
    }

    /**
     * One page of the metadata change log, or of the current state, as
     * `Client::getMetadataChanges()` returns it.
     *
     * Unsigned 64-bit values are ints, or decimal strings above `PHP_INT_MAX`. 128-bit values
     * (log ids, checksums, client ids) are decimal strings.
     */
    class MetadataChanges {
        /**
         * Continuation of a current state scan, null once it is complete.
         *
         * @var \Iggy\MetadataCurrentPageToken|null
         */
        public readonly ?\Iggy\MetadataCurrentPageToken $current_page_token;

        /**
         * More entries remain after `next`, or another state page exists.
         *
         * @var bool
         */
        public readonly bool $has_more;

        /**
         * Highest metadata operation the answering node applied.
         *
         * @var mixed
         */
        public readonly mixed $head_op;

        /**
         * Current state items, empty on change pages.
         *
         * @var array
         */
        public readonly array $items;

        /**
         * This node's log id as a decimal string, null before it applied op 1.
         *
         * @var string|null
         */
        public readonly ?string $log_id;

        /**
         * The cursor to send back. Present on `Ok`, echoed on `Behind`, null on `Expired` and
         * `Reset`. The last state page returns the anchor to follow from.
         *
         * @var \Iggy\MetadataChangeCursor|null
         */
        public readonly ?\Iggy\MetadataChangeCursor $next;

        /**
         * Lowest whole operation from which the requested groups are complete.
         *
         * @var mixed
         */
        public readonly mixed $oldest_op;

        /**
         * `Changes` for `earliest`, `latest` and `after`, `Current` for state pages.
         *
         * @var \Iggy\MetadataChangePhase
         */
        public readonly \Iggy\MetadataChangePhase $phase;

        /**
         * Change records in `(op, ordinal)` order, empty on state pages.
         *
         * @var array
         */
        public readonly array $records;

        /**
         * The requested groups are complete for every timestamp above this value in
         * microseconds, 0 when nothing was evicted.
         *
         * @var mixed
         */
        public readonly mixed $retained_since;

        public readonly \Iggy\MetadataChangeStatus $status;

        public function __construct() {}

        /**
         * Decodes the response payload of the raw `metadata.changes` command (code 17), as
         * `Client::sendBinaryRequest()` returns it.
         *
         * @param string $payload
         * @return \Iggy\MetadataChanges
         */
        public static function decode(string $payload): \Iggy\MetadataChanges {}

        /**
         * Reads the JSON body `GET /metadata/changes` returns.
         *
         * @param string $json
         * @return \Iggy\MetadataChanges
         */
        public static function fromJson(string $json): \Iggy\MetadataChanges {}
    }

    /**
     * A created consumer group with the topic's resulting group count.
     */
    class MetadataConsumerGroupCreated {
        /**
         * The topic's consumer group count after the change.
         *
         * @var int
         */
        public readonly int $consumer_groups_count;

        public readonly int $group_id;

        public readonly string $name;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * A removed consumer group with the topic's resulting group count.
     */
    class MetadataConsumerGroupDeleted {
        /**
         * The topic's consumer group count after the change.
         *
         * @var int
         */
        public readonly int $consumer_groups_count;

        public readonly int $group_id;

        public readonly string $name;

        /**
         * The operation of the delete request when the delete completed later, else null.
         *
         * @var mixed
         */
        public readonly mixed $requested_op;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * A `consumer_groups` current state item.
     */
    class MetadataConsumerGroupItem {
        public readonly int $group_id;

        public readonly string $name;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * One current state item of a `MetadataChangeStart::current()` page.
     */
    class MetadataCurrentItem {
        /**
         * The typed body `group` names, or a `MetadataUnknownItem`.
         *
         * @var mixed
         */
        public readonly mixed $body;

        /**
         * The group, null for an item this build does not know.
         *
         * @var \Iggy\MetadataChangeGroup|null
         */
        public readonly ?\Iggy\MetadataChangeGroup $group;

        public function __construct() {}
    }

    /**
     * Opaque continuation of a current state scan. Send it back unchanged in
     * `MetadataChangeStart::current()` with the same groups.
     *
     * Casting it to string gives its `cs1_` text, which `parse()` reads back.
     */
    class MetadataCurrentPageToken {
        /**
         * The cursor captured before the scan's first page.
         *
         * @var \Iggy\MetadataChangeCursor
         */
        public readonly \Iggy\MetadataChangeCursor $anchor;

        /**
         * The groups the scan was started with, in code order.
         *
         * @var array
         */
        public readonly array $groups;

        /**
         * The group of the last item returned.
         *
         * @var \Iggy\MetadataChangeGroup
         */
        public readonly \Iggy\MetadataChangeGroup $last_group;

        /**
         * The key of the last item returned, in the page token key layout.
         *
         * @var string
         */
        public readonly string $last_key;

        /**
         * The highest head any page of the scan reported so far.
         *
         * @var mixed
         */
        public readonly mixed $required_head;

        public function __construct() {}

        /**
         * @return string
         */
        public function __toString(): string {}

        /**
         * Reads a page token from its `cs1_` text. Anything else throws `Invalid command`
         * (code 3).
         *
         * @param string $text
         * @return \Iggy\MetadataCurrentPageToken
         */
        public static function parse(string $text): \Iggy\MetadataCurrentPageToken {}
    }

    /**
     * A `consumer_group_members` current state item.
     */
    class MetadataMemberItem {
        /**
         * The member's client id as a decimal string.
         *
         * @var string
         */
        public readonly string $client_id;

        public readonly int $group_id;

        public readonly int $member_id;

        /**
         * Installed partitions, ascending.
         *
         * @var array
         */
        public readonly array $partition_ids;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * A member that joined a consumer group.
     */
    class MetadataMemberJoined {
        /**
         * The member's client id as a decimal string.
         *
         * @var string
         */
        public readonly string $client_id;

        public readonly int $group_id;

        public readonly int $member_id;

        public readonly int $members_count;

        /**
         * Installed partitions, normally none because a handover installs them.
         *
         * @var array
         */
        public readonly array $partition_ids;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * A member that left a consumer group.
     */
    class MetadataMemberLeft {
        /**
         * The member's client id as a decimal string.
         *
         * @var string
         */
        public readonly string $client_id;

        public readonly int $group_id;

        public readonly int $member_id;

        public readonly int $members_count;

        public readonly \Iggy\MetadataMemberLeftReason $reason;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * Why a consumer group member was removed.
     */
    enum MetadataMemberLeftReason: string {
      case Left = 'left';
      case SessionEnded = 'session_ended';
    }

    /**
     * A completed partition handover.
     */
    class MetadataPartitionHandedOver {
        public readonly int $group_id;

        /**
         * The new owner, null when the last member left.
         *
         * @var int|null
         */
        public readonly ?int $member_id;

        public readonly int $partition_id;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * A partition count change.
     */
    class MetadataPartitionsChanged {
        /**
         * The partition count after the change.
         *
         * @var int
         */
        public readonly int $partitions_count;

        /**
         * The deleted partition ids, ascending, empty on create.
         *
         * @var array
         */
        public readonly array $removed_partition_ids;

        /**
         * The operation of the delete request when the delete completed later, else null.
         *
         * @var mixed
         */
        public readonly mixed $requested_op;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * A `partitions` current state item.
     */
    class MetadataPartitionsItem {
        public readonly int $partitions_count;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * Why a user's public permission set changed.
     */
    enum MetadataPermissionsUpdatedReason: string {
      case Updated = 'updated';
      case ResourceDeleted = 'resource_deleted';
    }

    /**
     * A registered session, and a `sessions` current state item.
     */
    class MetadataSession {
        /**
         * The session's client id as a decimal string.
         *
         * @var string
         */
        public readonly string $client_id;

        /**
         * The session epoch.
         *
         * @var mixed
         */
        public readonly mixed $session;

        public readonly mixed $user_created_at;

        public readonly int $user_id;

        public function __construct() {}
    }

    /**
     * A closed session.
     */
    class MetadataSessionClosed {
        /**
         * The session's client id as a decimal string.
         *
         * @var string
         */
        public readonly string $client_id;

        public readonly \Iggy\MetadataSessionClosedReason $reason;

        /**
         * The session epoch.
         *
         * @var mixed
         */
        public readonly mixed $session;

        public readonly mixed $user_created_at;

        public readonly int $user_id;

        public function __construct() {}
    }

    /**
     * Why a session was closed.
     */
    enum MetadataSessionClosedReason: string {
      case Logout = 'logout';
      case Expired = 'expired';
    /**
     * A user delete, deactivation, password change, or delete of the session's token.
     */
      case Revoked = 'revoked';
    }

    /**
     * A stream after a create or update, and a `streams` current state item.
     */
    class MetadataStreamChange {
        /**
         * Stream creation time in microseconds.
         *
         * @var mixed
         */
        public readonly mixed $created_at;

        /**
         * Options the server filled in, including the key source and fingerprints.
         *
         * @var array|null
         */
        public readonly ?array $derived_options;

        public readonly string $name;

        /**
         * The kind of each value in `options` and `derived_options`, as `StreamDetails::$option_kinds`
         * returns them, or null when `options_unreadable`.
         *
         * @var array|null
         */
        public readonly ?array $option_kinds;

        /**
         * Options the creating client set, as `StreamDetails::$options` returns them, or null
         * when `options_unreadable`. Key material is never returned.
         *
         * @var array|null
         */
        public readonly ?array $options;

        /**
         * The server could not read the stream's stored options. Keep the previous values.
         *
         * @var bool
         */
        public readonly bool $options_unreadable;

        /**
         * The operation that created the stream, which tells it from an earlier stream with
         * the same id.
         *
         * @var mixed
         */
        public readonly mixed $stream_created_op;

        /**
         * Stream id. Ids are reused after a delete.
         *
         * @var int
         */
        public readonly int $stream_id;

        public function __construct() {}
    }

    /**
     * A removed stream.
     */
    class MetadataStreamDeleted {
        public readonly mixed $created_at;

        public readonly string $name;

        /**
         * The operation of the delete request when the delete completed later, else null.
         *
         * @var mixed
         */
        public readonly mixed $requested_op;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public function __construct() {}
    }

    /**
     * A created personal access token, and a `personal_access_tokens` current state item.
     * Never the token itself.
     */
    class MetadataTokenChange {
        /**
         * Expiry in microseconds, null for a token that never expires.
         *
         * @var mixed
         */
        public readonly mixed $expiry;

        public readonly string $name;

        public readonly mixed $user_created_at;

        public readonly int $user_id;

        public function __construct() {}
    }

    /**
     * A removed personal access token.
     */
    class MetadataTokenDeleted {
        public readonly string $name;

        public readonly \Iggy\MetadataTokenDeletedReason $reason;

        public readonly mixed $user_created_at;

        public readonly int $user_id;

        public function __construct() {}
    }

    /**
     * Why a personal access token was removed.
     */
    enum MetadataTokenDeletedReason: string {
      case Deleted = 'deleted';
      case Expired = 'expired';
    }

    /**
     * A topic after a create or update.
     */
    class MetadataTopicChange {
        public readonly mixed $created_at;

        /**
         * Options the server filled in from its catalog defaults.
         *
         * @var array|null
         */
        public readonly ?array $derived_options;

        public readonly string $name;

        /**
         * The kind of each value in `options` and `derived_options`, as `StreamDetails::$option_kinds`
         * returns them, or null when `options_unreadable`.
         *
         * @var array|null
         */
        public readonly ?array $option_kinds;

        /**
         * Options the creating or updating client set, or null when `options_unreadable`.
         *
         * @var array|null
         */
        public readonly ?array $options;

        /**
         * The server could not read the topic's stored options. Keep the previous values.
         *
         * @var bool
         */
        public readonly bool $options_unreadable;

        public readonly int $partitions_count;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        /**
         * The operation that created the topic, which tells it from an earlier topic with the
         * same id.
         *
         * @var mixed
         */
        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * A removed topic.
     */
    class MetadataTopicDeleted {
        public readonly mixed $created_at;

        public readonly string $name;

        /**
         * The operation of the delete request when the delete completed later, else null.
         *
         * @var mixed
         */
        public readonly mixed $requested_op;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * A `topics` current state item. Partition counts come as `partitions` items.
     */
    class MetadataTopicItem {
        public readonly mixed $created_at;

        /**
         * Options the server filled in from its catalog defaults.
         *
         * @var array|null
         */
        public readonly ?array $derived_options;

        public readonly string $name;

        /**
         * The kind of each value in `options` and `derived_options`, as `StreamDetails::$option_kinds`
         * returns them, or null when `options_unreadable`.
         *
         * @var array|null
         */
        public readonly ?array $option_kinds;

        /**
         * Options the creating or updating client set, or null when `options_unreadable`.
         *
         * @var array|null
         */
        public readonly ?array $options;

        /**
         * The server could not read the topic's stored options.
         *
         * @var bool
         */
        public readonly bool $options_unreadable;

        public readonly mixed $stream_created_op;

        public readonly int $stream_id;

        public readonly mixed $topic_created_op;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * A record of a group or kind this build does not know. A mirror stops on it rather than
     * skip a possible state change.
     */
    class MetadataUnknownChange {
        /**
         * The raw body on binary transports, or the record's whole JSON object over HTTP.
         *
         * @var string
         */
        public readonly string $body;

        /**
         * The group code on binary transports, or the group name over HTTP.
         *
         * @var mixed
         */
        public readonly mixed $group;

        /**
         * The kind code on binary transports, or the kind name over HTTP.
         *
         * @var mixed
         */
        public readonly mixed $kind;

        public function __construct() {}
    }

    /**
     * A current state item of a group this build does not know.
     */
    class MetadataUnknownItem {
        /**
         * The raw body on binary transports, or the item's whole JSON object over HTTP.
         *
         * @var string
         */
        public readonly string $body;

        /**
         * The group code on binary transports, or the group name over HTTP.
         *
         * @var mixed
         */
        public readonly mixed $group;

        public function __construct() {}
    }

    /**
     * A user after a create or update, and a `users` current state item.
     */
    class MetadataUserChange {
        /**
         * Options the server filled in.
         *
         * @var array|null
         */
        public readonly ?array $derived_options;

        /**
         * The kind of each value in `options` and `derived_options`, as `StreamDetails::$option_kinds`
         * returns them, or null when `options_unreadable`.
         *
         * @var array|null
         */
        public readonly ?array $option_kinds;

        /**
         * Options the creating client set, or null when `options_unreadable`.
         *
         * @var array|null
         */
        public readonly ?array $options;

        /**
         * The server could not read the user's stored options.
         *
         * @var bool
         */
        public readonly bool $options_unreadable;

        /**
         * The public permission set in the shape `GET /users/{id}` returns, null when the
         * user has none.
         *
         * @var array|null
         */
        public readonly ?array $permissions;

        /**
         * `active` or `inactive`.
         *
         * @var string
         */
        public readonly string $status;

        /**
         * User creation time in microseconds, which tells the user from an earlier user with
         * the same id.
         *
         * @var mixed
         */
        public readonly mixed $user_created_at;

        /**
         * User id. Ids are reused after a delete.
         *
         * @var int
         */
        public readonly int $user_id;

        public readonly string $username;

        public function __construct() {}
    }

    /**
     * A deleted user, or one whose password changed.
     */
    class MetadataUserIdentity {
        public readonly mixed $user_created_at;

        public readonly int $user_id;

        public readonly string $username;

        public function __construct() {}
    }

    /**
     * A user's public permission set after a change.
     */
    class MetadataUserPermissionsUpdated {
        /**
         * The public permission set after the change, null when the user has none.
         *
         * @var array|null
         */
        public readonly ?array $permissions;

        public readonly \Iggy\MetadataPermissionsUpdatedReason $reason;

        public readonly mixed $user_created_at;

        public readonly int $user_id;

        public readonly string $username;

        public function __construct() {}
    }

    /**
     * One option key as the server's catalog describes it.
     */
    class OptionSpec {
        /**
         * A node that does not understand the key must not serve the resource.
         *
         * @var bool
         */
        public readonly bool $critical;

        /**
         * The default in the kind's binary encoding, an empty string when the key has none.
         *
         * @var string
         */
        public readonly string $default_value;

        public readonly string $description;

        public readonly string $key;

        /**
         * The value kind, for example `string`, `uint64` or `raw`.
         *
         * @var string
         */
        public readonly string $kind;

        /**
         * Computed by the server and returned on reads, never accepted.
         *
         * @var bool
         */
        public readonly bool $read_only;

        /**
         * An update may reset the key to its default.
         *
         * @var bool
         */
        public readonly bool $resettable;

        /**
         * Accepted on create, never returned by a read.
         *
         * @var bool
         */
        public readonly bool $secret;

        /**
         * An update may set the key.
         *
         * @var bool
         */
        public readonly bool $updatable;

        public function __construct() {}
    }

    /**
     * The resource whose option catalog `Client::describeOptions()` reads.
     */
    enum OptionsScope: string {
      case Topic = 'topic';
      case Stream = 'stream';
      case User = 'user';
    }

    /**
     * The order of a list page. Values are the HTTP API names.
     */
    enum PageOrder: string {
      case Id = 'id';
      case Created = 'created';
    }

    /**
     * One partition of a topic.
     */
    class Partition {
        /**
         * Creation time in microseconds.
         *
         * @var int
         */
        public readonly int $created_at;

        public readonly int $current_offset;

        public readonly int $id;

        /**
         * Node ids among `members` that the partition's primary last reported in sync and that
         * are up. Empty until the primary first reports, and while no member that is up can
         * lead it.
         *
         * @var array
         */
        public readonly array $in_sync_members;

        /**
         * Node ids that store the partition, in member order. While one is down, a write still
         * commits if a quorum of the others is in sync.
         *
         * @var array
         */
        public readonly array $members;

        public readonly int $messages_count;

        public readonly int $segments_count;

        public readonly int $size_bytes;

        public function __construct() {}
    }

    /**
     * Reads the partitions of a topic in batches, with routing, prefetch and the position of each
     * partition inside. Build one with `Client::reader()` or `Client::groupReader()`.
     *
     * Each partition delivers its batches in offset order, from its first read, from each `seek()`
     * and from each new assignment to a group member. The `commit` of its `PollOptions` says when
     * offsets are stored. With `CommitPolicy::manual()` and `CommitPolicy::auto()`, `commit()` stores the
     * offset of a checkpoint, and `CommitPolicy::auto()` also stores the latest counted position by
     * itself, which `mark()` counts under `CommitAfter::Marked`. With `CommitPolicy::onRead()`, the server
     * stores the offset of each reply, the reader reads only while `next()` waits and then fills its
     * budget (one fetch per primary that may wait for messages, the partitions with messages left
     * behind spread over the other slots), a `seek()` to an offset stores the offset before it, and
     * `close()` moves the offset back to the last delivered message. Destroying the reader without
     * `close()` stops it without waiting, moves no offset back and does not leave the group. Under
     * `onRead()`, such a reader or a crash loses the batches that the server stored before the
     * application took them, up to the effective budget, which holds at least 32 batches.
     */
    class PartitionReader {
        public function __construct() {}

        /**
         * Stops the reader. After started seek writes and committing reads settle, final owner
         * checks, offset stores, `onRead()` rewinds and group leave share ten seconds. Under
         * `CommitPolicy::manual()` it commits nothing, and under `CommitPolicy::auto()` it stores the
         * latest counted position of each partition. A group reader then leaves its group. A second call does nothing, and
         * every other method of a closed reader throws.
         *
         * Under `CommitPolicy::onRead()`, it moves the offset of each partition with undelivered
         * batches back to its last delivered message, and the first failed store is thrown.
         * A blocked partition throws `PartitionLaneBlocked` (14009). Resolve any offset write with `resolveOperation()` before another reader starts. Use `abandonOperation()` for an unresolved poll.
         *
         * @return void
         */
        public function close(): void {}

        /**
         * Stores the offset of a checkpoint that this reader delivered. The commits of one
         * partition go out in order.
         *
         * A checkpoint of an older generation of its partition, or at or below the last commit of
         * its generation, stores nothing. A checkpoint that this reader did not deliver, and every
         * commit under `CommitPolicy::onRead()`, fail with `InvalidCommand` (3).
         *
         * PHP cannot cancel the call, so it ends at a deadline 10 s after its start: after a
         * refusal for an earlier owner (5009), the read of the new owner retries only until then,
         * and the call throws the refusal.
         *
         * @param \Iggy\Checkpoint $checkpoint
         * @return void
         */
        public function commit(\Iggy\Checkpoint $checkpoint): void {}

        /**
         * Counts a checkpoint that this reader delivered under `CommitPolicy::auto()` and stores
         * nothing now: the policy stores the latest counted position of its partition. Without
         * `CommitPolicy::auto()`, and for a checkpoint that this reader did not deliver, it throws
         * `InvalidCommand` (3).
         *
         * @param \Iggy\Checkpoint $checkpoint
         * @return void
         */
        public function mark(\Iggy\Checkpoint $checkpoint): void {}

        /**
         * The next batch of one partition. It is never empty. Without `timeout_micros`, the call
         * blocks until a batch arrives. With it, the call returns null when no batch arrives in
         * that time, and a later batch stays in the reader for the next call. A timeout of 0 does
         * not wait: it returns a batch only if one has already arrived.
         *
         * A failed read throws Iggy\Exception\ReadException. The reader stays usable and retries
         * by itself. `HistoryUnavailable` (87) stops its partition until `seek()`. Under
         * `CommitPolicy::onRead()`, if `lost` gives a range or `revoked` is true, call `next()`
         * again without abandoning or seeking. For a blocked partition, call `resolveOperation()` first to settle a retained offset store or delete. A committing poll reports `FetchProgressUncertain` or, over HTTP, `FeatureUnavailable`. Call `abandonOperation()` for that poll. Abandoning an unresolved write discards its outcome. Resume a stopped partition with `seek()` even if a late binary reply freed it and abandonment reports `not_retained`.
         *
         * @param mixed $timeout_micros
         * @return \Iggy\PolledMessages|null
         */
        public function next(mixed $timeout_micros = null): ?\Iggy\PolledMessages {}

        /**
         * The partitions that the reader reads: those of a standalone consumer, or the current
         * assignment of a group member.
         *
         * @return array
         */
        public function partitions(): array {}

        /**
         * Sets the next read position of a partition and starts a new generation of it. It drops
         * the queued batches of the partition, ignores its late replies and resumes a stopped
         * partition.
         *
         * Under `CommitPolicy::onRead()`, a seek to an offset above 0 first stores the offset before
         * it, under the history of a continuation or else of the last delivered message, so a
         * restart resumes at the new position. A seek to offset 0 or `PollingStrategy::first()`
         * deletes the stored offset under the same history when the server holds one, because the
         * commit of a read never moves the offset back. A seek to a timestamp first reads one
         * message at the timestamp without a commit, and then acts as a seek to the offset of that
         * message. Without such a message it stores nothing. A failed read, lookup, store or delete
         * fails the seek with its exception and nothing moves. Every other seek stores nothing. The
         * new position waits for the end of the committing read in flight, whose reply the new
         * generation drops. The call ends at a deadline 10 s after its start, as `commit()` does.
         *
         * A partition that the reader does not read, and a continuation of another partition,
         * fail with `InvalidCommand` (3). A partition that left its group assignment or whose stored
         * offset another member advanced fails with `ConsumerGroupPartitionNotOwned` (5009; VSR
         * client ID `0` means a local ownership check). Under `CommitPolicy::onRead()`, a lost read
         * that cannot be separated from a retention trim after an owner change fails with
         * `FetchProgressUncertain` (14010), and a read with an unknown outcome fails with
         * `PartitionLaneBlocked` (14009). Resolve any offset write with `resolveOperation()` first. Use `abandonOperation()` for an unresolved poll.
         *
         * @param int $partition_id
         * @param \Iggy\PollingStrategy $start
         * @return void
         */
        public function seek(int $partition_id, \Iggy\PollingStrategy $start): void {}
    }

    /**
     * One page of the partitions of a topic, as `Client::getPartitionsPage()` returns it.
     */
    class PartitionsPage {
        /**
         * The partitions of the page, each an `Iggy\Partition`.
         *
         * The items are rebuilt on each getter call, so cache the array in PHP if you read it
         * more than once.
         *
         * @var array
         */
        public readonly array $items;

        /**
         * The `cursor` of the next page of the same query, null on the last page. A page can be
         * empty and still have one.
         *
         * @var string|null
         */
        public readonly ?string $next;

        public function __construct() {}
    }

    /**
     * Client-wide limits for active and retained mutation frames, including queued writer bytes.
     */
    class PendingOperationsConfig {
        public readonly int $max_bytes;

        public readonly int $max_operations;

        /**
         * Defaults to 256 operations and 64 MiB of headers and bodies.
         *
         * @param mixed $max_operations
         * @param mixed $max_bytes
         */
        public function __construct(mixed $max_operations = null, mixed $max_bytes = null) {}
    }

    /**
     * A poll that runs in the background, from `Client::startPollMessages()`. Wait for its batch in
     * steps, or cancel it. Destroying it cancels the poll. A finished poll with
     * `CommitPolicy::onRead()` skips its messages if nobody calls `wait()`.
     */
    class PendingPoll {
        public function __construct() {}

        /**
         * Requests cancellation once. A completed poll keeps its result for one `wait()`.
         * On binary transports a parked `onRead()` poll that accepts cancellation stores nothing.
         * If the server can still commit, `cancel()` waits up to two seconds for its reply. A later
         * `wait()` can still return the batch or report uncertainty until the original poll settles.
         * Over HTTP cancellation stops the local wait. The server can still commit the offset.
         * If progress is blocked, check the stored offset and use `abandonOperation()` to resume.
         *
         * @return void
         */
        public function cancel(): void {}

        /**
         * The batch of the poll. Without `timeout_micros`, the call blocks until the poll ends.
         * With it, the call returns null while the poll still runs. A deferred poll that found no
         * message in its max wait returns an empty batch. A failed poll throws, and so does a call
         * after the batch was returned or after an aborted poll was cancelled. If `cancel()` ran
         * after the poll had already finished (or while a committing reply was already on its way),
         * one subsequent `wait()` still returns that batch or throws its error.
         *
         * @param mixed $timeout_micros
         * @return \Iggy\PolledMessages|null
         */
        public function wait(mixed $timeout_micros = null): ?\Iggy\PolledMessages {}
    }

    /**
     * The limits of one read: a poll of one partition, or a fetch that a partition reader sends
     * for several partitions of one primary. A fetch applies `count`, `min_count` and `max_bytes`
     * to all of its partitions together. A reader that commits nothing runs several fetches at
     * once, each within these limits, for partitions with more messages waiting.
     */
    class PollOptions {
        public readonly \Iggy\CommitPolicy $commit;

        public readonly int $count;

        public readonly int $max_bytes;

        public readonly int $max_wait_micros;

        public readonly int $min_count;

        /**
         * Every argument left null keeps its default: up to 1000 messages, no wait, at least 1
         * message, 1 MiB and `CommitPolicy::manual()`.
         *
         * `max_wait_micros` is at most 600 seconds, and the server waits that long for
         * `min_count` messages, which must be 1 to `count`. A reader or a consumer that waits 0
         * polls an idle topic in a busy loop, so give it a wait. A reply holds at most
         * `max_bytes`, and a message larger than that comes alone. Invalid limits are refused
         * here, before anything is sent.
         *
         * @param mixed $count
         * @param mixed $max_wait_micros
         * @param mixed $min_count
         * @param mixed $max_bytes
         * @param \Iggy\CommitPolicy|null $commit
         */
        public function __construct(mixed $count = null, mixed $max_wait_micros = null, mixed $min_count = null, mixed $max_bytes = null, ?\Iggy\CommitPolicy $commit = null) {}
    }

    /**
     * A PHP class representing one batch of one partition.
     */
    class PolledMessages {
        public readonly int $count;

        /**
         * The offset of the newest message in the partition when the batch was read.
         *
         * @var int
         */
        public readonly int $current_offset;

        /**
         * The messages of the batch, in offset order.
         *
         * Each read of this property copies the messages, so keep the result in a variable to
         * read them more than once.
         *
         * @var array
         */
        public readonly array $messages;

        public readonly int $partition_id;

        public function __construct() {}

        /**
         * The position after the last message, to commit the whole batch. Null for an empty
         * batch.
         *
         * @return \Iggy\Checkpoint|null
         */
        public function checkpoint(): ?\Iggy\Checkpoint {}

        /**
         * The position after the message at `index`, to commit a processed part of the batch.
         * Null for an index out of range.
         *
         * @param int $index
         * @return \Iggy\Checkpoint|null
         */
        public function checkpointAt(int $index): ?\Iggy\Checkpoint {}

        /**
         * The position after the batch, for the next read of its partition.
         *
         * After the last message it is the next offset. An empty batch keeps the start of its
         * request, except that `first()` becomes offset 0, so a start can take more than one read.
         * The continuation belongs to the partition of the batch, and a read of another partition
         * refuses it with `InvalidCommand` (3). It keeps the partition history of the batch, so a
         * read after the partition was recreated fails with `HistoryUnavailable` (87).
         *
         * @return \Iggy\PollingStrategy
         */
        public function continuation(): \Iggy\PollingStrategy {}
    }

    class PollingStrategy {
        public function __construct() {}

        /**
         * @return \Iggy\PollingStrategy
         */
        public static function first(): \Iggy\PollingStrategy {}

        /**
         * @return \Iggy\PollingStrategy
         */
        public static function last(): \Iggy\PollingStrategy {}

        /**
         * @return \Iggy\PollingStrategy
         */
        public static function next(): \Iggy\PollingStrategy {}

        /**
         * @param int $value
         * @return \Iggy\PollingStrategy
         */
        public static function offset(int $value): \Iggy\PollingStrategy {}

        /**
         * Poll messages at or after a UNIX timestamp expressed in microseconds.
         *
         * @param int $value
         * @return \Iggy\PollingStrategy
         */
        public static function timestamp(int $value): \Iggy\PollingStrategy {}

        /**
         * Poll messages at or after a UNIX timestamp expressed in microseconds.
         *
         * @param int $value
         * @return \Iggy\PollingStrategy
         */
        public static function timestampMicros(int $value): \Iggy\PollingStrategy {}

        /**
         * Poll messages at or after a UNIX timestamp expressed in seconds.
         *
         * @param int $value
         * @return \Iggy\PollingStrategy
         */
        public static function timestampSeconds(int $value): \Iggy\PollingStrategy {}
    }

    /**
     * A PHP class representing a received message.
     *
     * This class wraps a Rust message, allowing PHP code to access its payload and metadata.
     */
    class ReceiveMessage {
        public function __construct() {}

        /**
         * Retrieves the position after this message, which commits it and every earlier message
         * of its partition.
         *
         * It keeps the partition incarnation and owner that delivered the message, so a commit
         * after the partition was recreated is refused instead of landing on the newer partition.
         * If the consumer group owner changed while the partition stayed assigned, `commit()` checks
         * the server's stored offset against this reader or consumer's own progress and retries under
         * the installed owner only when the offset is consistent; conflicting progress ends the
         * assignment and fails with `ConsumerGroupPartitionNotOwned` (5009). Only the reader or the
         * consumer that delivered the message accepts it in `commit()`.
         *
         * @return \Iggy\Checkpoint
         */
        public function checkpoint(): \Iggy\Checkpoint {}

        /**
         * Retrieves the checksum of the received message.
         *
         * The checksum represents the integrity of the message within its topic.
         *
         * @return string
         */
        public function checksum(): string {}

        /**
         * Retrieves the id of the received message.
         *
         * The id represents unique identifier of the message within its topic.
         *
         * @return string
         */
        public function id(): string {}

        /**
         * Retrieves the length of the received message.
         *
         * The length represents the length of the payload.
         *
         * @return int
         */
        public function length(): int {}

        /**
         * Retrieves the offset of the received message.
         *
         * The offset represents the position of the message within its topic.
         *
         * @return int
         */
        public function offset(): int {}

        /**
         * Retrieves when the producer created the message, in microseconds. The server sets it for a
         * message that it receives over HTTP.
         *
         * @return int
         */
        public function originTimestamp(): int {}

        /**
         * Retrieves the partition this message belongs to.
         *
         * @return int
         */
        public function partitionId(): int {}

        /**
         * Retrieves the payload of the received message.
         *
         * The payload is returned as a PHP string, which can represent both text and binary data.
         * The bytes are copied into a PHP string on each getter call; cache the result in PHP if
         * the payload will be read repeatedly.
         *
         * @return string
         */
        public function payload(): string {}

        /**
         * Retrieves the timestamp of the received message.
         *
         * The timestamp represents the time of the message within its topic.
         *
         * @return int
         */
        public function timestamp(): int {}

        /**
         * Retrieves the user headers of the received message.
         *
         * The array is empty when the message has none, and when their bytes are not a list of
         * key-value fields: a field that is cut off, a kind of 0, a field of 0 or more than 255
         * bytes, or a key without a value. A well-formed list throws `InvalidHeaderKind` (4040) for a
         * kind that this build does not know, and `InvalidHeaderKey` (4018) or `InvalidHeaderValue`
         * (4019) for a field whose length does not fit its kind, such as a `uint32` of 3 bytes. The
         * `key` and `value` of a header throw `InvalidUtf8` (81) for a `string` that is not UTF-8,
         * and `InvalidHeaderValue` (4019) for a `bool` other than 0 or 1.
         *
         * They come in the order of their keys, not in the order of the producer. The headers are
         * rebuilt on each call, so cache the array in PHP if you read it more than once.
         *
         * @return array
         */
        public function userHeaders(): array {}
    }

    /**
     * A PHP class representing a message to be sent.
     */
    class SendMessage {
        public readonly string $id;

        /**
         * The bytes are copied into a PHP string on each getter call; cache the result in PHP if
         * the payload will be read repeatedly.
         *
         * @var string
         */
        public readonly string $payload;

        /**
         * The user headers in the order of their keys, rebuilt on each getter call.
         *
         * @var array
         */
        public readonly array $user_headers;

        /**
         * Constructs a new `SendMessage` instance from a PHP string.
         *
         * PHP strings are byte strings, so this accepts both text and binary payloads.
         * `user_headers` is a list of `Iggy\UserHeader`, and a key that comes twice is refused.
         * `id` is an unsigned 128-bit number, as an int or a decimal string. Null and 0 give the
         * message a random id when it is sent.
         *
         * @param string $data
         * @param array|null $user_headers
         * @param mixed $id
         */
        public function __construct(string $data, ?array $user_headers = null, mixed $id = null) {}
    }

    /**
     * A PHP class representing where one partition's batch was committed.
     */
    class SendMessagesConfirmation {
        /**
         * The offset assigned to the first message of the batch in this partition.
         *
         * Delivery is at-least-once, so an earlier retry may already have committed the
         * same batch at a lower offset. The value never implies uniqueness.
         *
         * Confirmation follows VSR quorum commit. Persisted message durability also
         * requires recoverable stable-storage copies on the quorum.
         *
         * @var int
         */
        public readonly int $base_offset;

        public readonly int $partition_id;

        public readonly int $stream_id;

        public readonly int $topic_id;

        public function __construct() {}
    }

    /**
     * A PHP class representing the commit confirmations of a send.
     */
    class SendMessagesResponse {
        /**
         * One confirmation per partition the batch landed in.
         *
         * The list is empty when the server reports no offsets. A server can commit a
         * batch it has no offsets to describe, so check for an empty array instead of
         * indexing.
         *
         * The confirmations are rebuilt on each getter call; cache the result in PHP if
         * they will be read repeatedly.
         *
         * @var array
         */
        public readonly array $confirmations;

        public function __construct() {}
    }

    /**
     * One stream of `Client::getStreams()` or of a `StreamsPage`.
     */
    class Stream {
        /**
         * Creation time in microseconds.
         *
         * @var int
         */
        public readonly int $created_at;

        /**
         * Options the server filled in, including the read-only encryption projections.
         *
         * @var array
         */
        public readonly array $derived_options;

        /**
         * Fingerprints of the server keys that wrap the stream's key, comma-separated: one
         * outside a server key rotation. Null for a plaintext stream.
         *
         * @var string|null
         */
        public readonly ?string $encryption_kek_fingerprint;

        /**
         * Fingerprint of the stream's key, 16 lowercase hex characters. Compare it with
         * `Client::encryptionKeyFingerprint()` of a key you hold. Null for a plaintext stream.
         *
         * @var string|null
         */
        public readonly ?string $encryption_key_fingerprint;

        /**
         * Who chose the stream's at-rest key: `stream`, `server`, or `none` for a plaintext
         * stream. A source a newer server reports is returned as its text.
         *
         * @var string|null
         */
        public readonly ?string $encryption_key_source;

        public readonly int $id;

        public readonly int $messages_count;

        public readonly string $name;

        /**
         * The kind of each value in `options` and `derived_options`, as option name to a text such
         * as `string`, `uint64` or `raw`.
         *
         * @var array
         */
        public readonly array $option_kinds;

        /**
         * Options the creating client set, as option name to scalar value. Key material is
         * never returned.
         *
         * @var array
         */
        public readonly array $options;

        /**
         * The geo origin whose topics this shadow stream serves, such as `dc-a`. Null for any
         * stream that is not a shadow stream.
         *
         * @var string|null
         */
        public readonly ?string $shadow_origin;

        public readonly int $size_bytes;

        public readonly int $topics_count;

        public function __construct() {}
    }

    class StreamDetails {
        /**
         * Creation time in microseconds.
         *
         * @var int
         */
        public readonly int $created_at;

        /**
         * Options the server filled in, including the read-only encryption projections.
         *
         * @var array
         */
        public readonly array $derived_options;

        /**
         * Fingerprints of the server keys that wrap the stream's key, comma-separated: one
         * outside a server key rotation. Null for a plaintext stream.
         *
         * @var string|null
         */
        public readonly ?string $encryption_kek_fingerprint;

        /**
         * Fingerprint of the stream's key, 16 lowercase hex characters. Compare it with
         * `Client::encryptionKeyFingerprint()` of a key you hold. Null for a plaintext stream.
         *
         * @var string|null
         */
        public readonly ?string $encryption_key_fingerprint;

        /**
         * Who chose the stream's at-rest key: `stream`, `server`, or `none` for a plaintext
         * stream. A source a newer server reports is returned as its text.
         *
         * @var string|null
         */
        public readonly ?string $encryption_key_source;

        public readonly int $id;

        public readonly int $messages_count;

        public readonly string $name;

        /**
         * The kind of each value in `options` and `derived_options`, as option name to a text such
         * as `string`, `uint64` or `raw`.
         *
         * @var array
         */
        public readonly array $option_kinds;

        /**
         * Options the creating client set, as option name to scalar value. Key material is
         * never returned.
         *
         * @var array
         */
        public readonly array $options;

        /**
         * The geo origin whose topics this shadow stream serves, such as `dc-a`. Null for any
         * stream that is not a shadow stream.
         *
         * @var string|null
         */
        public readonly ?string $shadow_origin;

        public readonly int $size_bytes;

        /**
         * One `Iggy\Topic` per topic of the stream.
         *
         * The topics are rebuilt on each getter call, so cache the array in PHP if you read it more
         * than once.
         *
         * @var array
         */
        public readonly array $topics;

        public readonly int $topics_count;

        public function __construct() {}
    }

    /**
     * Stream option keys, as the cases an update's reset list takes.
     *
     * No stream option is resettable in this release, so `Client::updateStream()` refuses every
     * case with the error the server would return. The source, fingerprint and shadow origin keys
     * are read-only.
     */
    enum StreamOptionKey: string {
      case Name = 'name';
      case EncryptionKey = 'encryption_key';
      case EncryptionKeySource = 'encryption_key_source';
      case EncryptionKeyFingerprint = 'encryption_key_fingerprint';
      case EncryptionKekFingerprint = 'encryption_kek_fingerprint';
      case ShadowOrigin = 'shadow_origin';
    }

    /**
     * One page of the streams, as `Client::getStreamsPage()` returns it.
     */
    class StreamsPage {
        /**
         * The streams of the page, each an `Iggy\Stream`.
         *
         * The items are rebuilt on each getter call, so cache the array in PHP if you read it
         * more than once.
         *
         * @var array
         */
        public readonly array $items;

        /**
         * The `cursor` of the next page of the same query, null on the last page. A page can be
         * empty and still have one.
         *
         * @var string|null
         */
        public readonly ?string $next;

        public function __construct() {}
    }

    /**
     * One topic of a `StreamDetails`, of `Client::getTopics()` or of a `TopicsPage`.
     */
    class Topic {
        /**
         * The shortest time between two uploads of the positions that stored consumer group
         * offsets wait for, in microseconds (a decimal string above `PHP_INT_MAX`). Null when the
         * topic sets none, and each node applies its own `[geo] consumer_offset_upload_interval`.
         *
         * @var mixed
         */
        public readonly mixed $consumer_offset_upload_interval_micros;

        /**
         * Creation time in microseconds.
         *
         * @var int
         */
        public readonly int $created_at;

        /**
         * Options the server filled in from its catalog defaults.
         *
         * @var array
         */
        public readonly array $derived_options;

        /**
         * The longest time a send waits for its upload to start, in microseconds (a decimal
         * string above `PHP_INT_MAX`). Null when the topic sets none, and each node applies its own
         * `[tiered_storage] fresh_upload_interval`.
         *
         * @var mixed
         */
        public readonly mixed $fresh_upload_interval_micros;

        /**
         * How a geo topic writes its messages, `geo`, `geo_tiered` or `geo_link`, fixed at
         * creation. Null for a normal topic.
         *
         * @var string|null
         */
        public readonly ?string $geo_mode;

        public readonly int $id;

        /**
         * The longest wait between two long-term rewrites of a partition, in microseconds (a
         * decimal string above `PHP_INT_MAX`). Null when the topic sets none, and each node applies
         * its own `[geo] long_term_rewrite_max_interval`.
         *
         * @var mixed
         */
        public readonly mixed $long_term_rewrite_max_interval_micros;

        public readonly int $messages_count;

        public readonly string $name;

        /**
         * The kind of each value in `options` and `derived_options`, as option name to a text such
         * as `string`, `uint64` or `raw`.
         *
         * @var array
         */
        public readonly array $option_kinds;

        /**
         * Options the creating or updating client set, as option name to scalar value.
         * Integers above `PHP_INT_MAX`, such as never-expire and unlimited
         * (18446744073709551615), are decimal strings.
         *
         * @var array
         */
        public readonly array $options;

        public readonly int $partitions_count;

        /**
         * How often a node uploads the changed positions of the topic's consumer groups, in
         * microseconds (a decimal string above `PHP_INT_MAX`). Null when the topic sets none, and
         * each node applies its own `[geo] positions_publish_interval`.
         *
         * @var mixed
         */
        public readonly mixed $positions_publish_interval_micros;

        /**
         * How long, after a node starts, the group polls of the topic's partitions wait for the
         * positions of the geo peers, in microseconds (a decimal string above `PHP_INT_MAX`). Null
         * when the topic sets none, and each node applies its own `[geo] positions_resume_timeout`.
         *
         * @var mixed
         */
        public readonly mixed $positions_resume_timeout_micros;

        /**
         * The most that readahead fetches in front of a sequential reader of the topic, in bytes (a
         * decimal string above `PHP_INT_MAX`). 0 turns readahead off. Null when the topic sets none,
         * and each node applies its own `[tiered_storage] read_ahead`.
         *
         * @var mixed
         */
        public readonly mixed $read_ahead;

        /**
         * The memory each node keeps for what the topic's reads fetch from the object store, in
         * bytes (a decimal string above `PHP_INT_MAX`). 0 keeps nothing they fetch. Null when the
         * topic sets none, and each node applies its own `[tiered_storage] read_cache_size`.
         *
         * @var mixed
         */
        public readonly mixed $read_cache_size;

        public readonly int $size_bytes;

        /**
         * How long the tombstone and the objects of the deleted topic stay in the object store, in
         * microseconds (a decimal string above `PHP_INT_MAX`). Null when the topic sets none, and
         * each node applies its own `[geo] tombstone_grace`.
         *
         * @var mixed
         */
        public readonly mixed $tombstone_grace_micros;

        /**
         * What the topic is, `normal` or `geo`, fixed at creation.
         *
         * @var string
         */
        public readonly string $topic_type;

        public function __construct() {}
    }

    class TopicDetails {
        /**
         * The shortest time between two uploads of the positions that stored consumer group
         * offsets wait for, in microseconds (a decimal string above `PHP_INT_MAX`). Null when the
         * topic sets none, and each node applies its own `[geo] consumer_offset_upload_interval`.
         *
         * @var mixed
         */
        public readonly mixed $consumer_offset_upload_interval_micros;

        /**
         * Creation time in microseconds.
         *
         * @var int
         */
        public readonly int $created_at;

        /**
         * Options the server filled in from its catalog defaults.
         *
         * @var array
         */
        public readonly array $derived_options;

        /**
         * The longest time a send waits for its upload to start, in microseconds (a decimal
         * string above `PHP_INT_MAX`). Null when the topic sets none, and each node applies its own
         * `[tiered_storage] fresh_upload_interval`.
         *
         * @var mixed
         */
        public readonly mixed $fresh_upload_interval_micros;

        /**
         * How a geo topic writes its messages, `geo`, `geo_tiered` or `geo_link`, fixed at
         * creation. Null for a normal topic.
         *
         * @var string|null
         */
        public readonly ?string $geo_mode;

        public readonly int $id;

        /**
         * The longest wait between two long-term rewrites of a partition, in microseconds (a
         * decimal string above `PHP_INT_MAX`). Null when the topic sets none, and each node applies
         * its own `[geo] long_term_rewrite_max_interval`.
         *
         * @var mixed
         */
        public readonly mixed $long_term_rewrite_max_interval_micros;

        public readonly int $messages_count;

        public readonly string $name;

        /**
         * The kind of each value in `options` and `derived_options`, as option name to a text such
         * as `string`, `uint64` or `raw`.
         *
         * @var array
         */
        public readonly array $option_kinds;

        /**
         * Options the creating or updating client set, as option name to scalar value.
         * Integers above `PHP_INT_MAX`, such as never-expire and unlimited
         * (18446744073709551615), are decimal strings.
         *
         * @var array
         */
        public readonly array $options;

        /**
         * One `Iggy\Partition` per partition of the topic.
         *
         * The partitions are rebuilt on each getter call; cache the result in PHP if they will
         * be read repeatedly.
         *
         * @var array
         */
        public readonly array $partitions;

        public readonly int $partitions_count;

        /**
         * How often a node uploads the changed positions of the topic's consumer groups, in
         * microseconds (a decimal string above `PHP_INT_MAX`). Null when the topic sets none, and
         * each node applies its own `[geo] positions_publish_interval`.
         *
         * @var mixed
         */
        public readonly mixed $positions_publish_interval_micros;

        /**
         * How long, after a node starts, the group polls of the topic's partitions wait for the
         * positions of the geo peers, in microseconds (a decimal string above `PHP_INT_MAX`). Null
         * when the topic sets none, and each node applies its own `[geo] positions_resume_timeout`.
         *
         * @var mixed
         */
        public readonly mixed $positions_resume_timeout_micros;

        /**
         * The most that readahead fetches in front of a sequential reader of the topic, in bytes (a
         * decimal string above `PHP_INT_MAX`). 0 turns readahead off. Null when the topic sets none,
         * and each node applies its own `[tiered_storage] read_ahead`.
         *
         * @var mixed
         */
        public readonly mixed $read_ahead;

        /**
         * The memory each node keeps for what the topic's reads fetch from the object store, in
         * bytes (a decimal string above `PHP_INT_MAX`). 0 keeps nothing they fetch. Null when the
         * topic sets none, and each node applies its own `[tiered_storage] read_cache_size`.
         *
         * @var mixed
         */
        public readonly mixed $read_cache_size;

        public readonly int $size_bytes;

        /**
         * How long the tombstone and the objects of the deleted topic stay in the object store, in
         * microseconds (a decimal string above `PHP_INT_MAX`). Null when the topic sets none, and
         * each node applies its own `[geo] tombstone_grace`.
         *
         * @var mixed
         */
        public readonly mixed $tombstone_grace_micros;

        /**
         * What the topic is, `normal` or `geo`, fixed at creation.
         *
         * @var string
         */
        public readonly string $topic_type;

        public function __construct() {}
    }

    /**
     * Topic option keys, as the cases an update's reset list takes.
     *
     * Only `MessageExpiry`, `MaxTopicSize`, `LocalRetentionAge` and `LocalRetentionSize` are
     * resettable in this release. The server refuses every other case with its own category. The
     * durations of a geo topic, from `FreshUploadInterval` on, and the read cache settings,
     * `ReadCacheSize` and `ReadAhead`, have no default to return to.
     */
    enum TopicOptionKey: string {
      case Name = 'name';
      case CompressionAlgorithm = 'compression_algorithm';
      case MessageExpiry = 'message_expiry';
      case MaxTopicSize = 'max_topic_size';
      case SegmentSize = 'segment_size';
      case Durability = 'durability';
      case ConsumerOffsetDurability = 'consumer_offset_durability';
      case PartitionResizePolicy = 'partition_resize_policy';
      case MessagesRequiredToSave = 'messages_required_to_save';
      case SizeOfMessagesRequiredToSave = 'size_of_messages_required_to_save';
      case PreallocateSegments = 'preallocate_segments';
      case ReplicationFactor = 'replication_factor';
      case SegmentMaxAge = 'segment_max_age';
      case TieredStorage = 'tiered_storage';
      case LocalRetentionAge = 'local_retention_age';
      case LocalRetentionSize = 'local_retention_size';
      case TopicType = 'topic_type';
      case GeoMode = 'geo_mode';
      case FreshUploadInterval = 'fresh_upload_interval';
      case ConsumerOffsetUploadInterval = 'consumer_offset_upload_interval';
      case PositionsPublishInterval = 'positions_publish_interval';
      case TombstoneGrace = 'tombstone_grace';
      case PositionsResumeTimeout = 'positions_resume_timeout';
      case LongTermRewriteMaxInterval = 'long_term_rewrite_max_interval';
      case ReadCacheSize = 'read_cache_size';
      case ReadAhead = 'read_ahead';
    }

    /**
     * One page of the topics of a stream, as `Client::getTopicsPage()` returns it.
     */
    class TopicsPage {
        /**
         * The topics of the page, each an `Iggy\Topic`.
         *
         * The items are rebuilt on each getter call, so cache the array in PHP if you read it
         * more than once.
         *
         * @var array
         */
        public readonly array $items;

        /**
         * The `cursor` of the next page of the same query, null on the last page. A page can be
         * empty and still have one.
         *
         * @var string|null
         */
        public readonly ?string $next;

        public function __construct() {}
    }

    /**
     * The ports of a `ClusterNode`.
     */
    class TransportEndpoints {
        public readonly int $http;

        public readonly int $quic;

        public readonly int $tcp;

        public readonly int $websocket;

        public function __construct() {}
    }

    /**
     * One user header of a message: a key and a value, each with its kind.
     *
     * Keys of different kinds can hold the same bytes, so the headers of a message are a list. If
     * every key is a string, `array_column($message->userHeaders(), 'value', 'key')` gives the
     * values by key.
     */
    class UserHeader {
        /**
         * The key in the PHP type of its kind, as `value` gives the value.
         *
         * @var mixed
         */
        public readonly mixed $key;

        public readonly string $key_kind;

        /**
         * The value in the PHP type of its kind. An integer above `PHP_INT_MAX` and every 128-bit
         * integer is a decimal string.
         *
         * @var mixed
         */
        public readonly mixed $value;

        public readonly string $value_kind;

        /**
         * A null kind is the one of the PHP type: `string`, `int64`, `float64` or `bool`.
         *
         * `string` takes a UTF-8 string and `raw` any string, both of 1 to 255 bytes. `bool` takes a
         * bool. `int8`, `int16`, `int32`, `int64`, `uint8`, `uint16` and `uint32` take an int in their
         * range. `uint64`, `int128` and `uint128` also take a decimal string, because a PHP int ends
         * at `PHP_INT_MAX`. `float32` and `float64` take a float or an int. A key or a value that does
         * not fit its kind throws here. A string of a wrong length throws `InvalidHeaderKey` (4018)
         * or `InvalidHeaderValue` (4019).
         *
         * @param mixed $key
         * @param mixed $value
         * @param string|null $key_kind
         * @param string|null $value_kind
         */
        public function __construct(mixed $key, mixed $value, ?string $key_kind = null, ?string $value_kind = null) {}
    }

    /**
     * One user of a `UsersPage`.
     */
    class UserInfo {
        /**
         * Creation time in microseconds.
         *
         * @var int
         */
        public readonly int $created_at;

        /**
         * Options the server filled in.
         *
         * @var array
         */
        public readonly array $derived_options;

        public readonly int $id;

        /**
         * The kind of each value in `options` and `derived_options`, as option name to a text such
         * as `string`, `uint64` or `raw`.
         *
         * @var array
         */
        public readonly array $option_kinds;

        /**
         * Options the creating client set, as option name to scalar value.
         *
         * @var array
         */
        public readonly array $options;

        /**
         * `active` or `inactive`.
         *
         * @var string
         */
        public readonly string $status;

        public readonly string $username;

        public function __construct() {}
    }

    /**
     * A user with its permissions.
     */
    class UserInfoDetails {
        /**
         * Creation time in microseconds.
         *
         * @var int
         */
        public readonly int $created_at;

        /**
         * Options the server filled in.
         *
         * @var array
         */
        public readonly array $derived_options;

        public readonly int $id;

        /**
         * The kind of each value in `options` and `derived_options`, as option name to a text such
         * as `string`, `uint64` or `raw`.
         *
         * @var array
         */
        public readonly array $option_kinds;

        /**
         * Options the creating client set, as option name to scalar value.
         *
         * @var array
         */
        public readonly array $options;

        /**
         * The permissions in the arrays that `Client::createUser()` takes, with every flag, or null
         * when the user has none.
         *
         * @var array|null
         */
        public readonly ?array $permissions;

        /**
         * `active` or `inactive`.
         *
         * @var string
         */
        public readonly string $status;

        public readonly string $username;

        public function __construct() {}
    }

    /**
     * One page of the users, as `Client::getUsersPage()` returns it.
     */
    class UsersPage {
        /**
         * The users of the page, each an `Iggy\UserInfo`.
         *
         * The items are rebuilt on each getter call, so cache the array in PHP if you read it
         * more than once.
         *
         * @var array
         */
        public readonly array $items;

        /**
         * The `cursor` of the next page of the same query, null on the last page. A page can be
         * empty and still have one.
         *
         * @var string|null
         */
        public readonly ?string $next;

        public function __construct() {}
    }
}

namespace Iggy\Exception {
    class AuthenticationException extends \Iggy\Exception\IggyException {
        public function __construct() {}
    }

    class ConnectionException extends \Iggy\Exception\IggyException {
        public function __construct() {}
    }

    /**
     * A failed read of one topic of a `GeoConsumer`, or of its search for shadow topics. The
     * consumer stays usable and the other topics read on.
     *
     * The code and the previous exception are those of a `ReadException`.
     */
    class GeoReadException extends \Iggy\Exception\IggyException {
        /**
         * As `first_missing` of a `ReadException`.
         *
         * @var int|null
         */
        public readonly ?int $first_missing;

        /**
         * As `is_lasting_refusal` of a `ReadException`.
         *
         * @var bool
         */
        public readonly bool $is_lasting_refusal;

        /**
         * As `lost` of a `ReadException`.
         *
         * @var array|null
         */
        public readonly ?array $lost;

        /**
         * The origin of the topic of the error, for `GeoConsumer::seek()`. Null for an error of the
         * consumer itself, such as a listing of the streams that failed.
         *
         * @var \Iggy\GeoOrigin|null
         */
        public readonly ?\Iggy\GeoOrigin $origin;

        /**
         * The partition of the error in the topic of `origin`, or null for an error of the whole
         * topic or of the consumer.
         *
         * @var int|null
         */
        public readonly ?int $partition_id;

        /**
         * As `revoked` of a `ReadException`.
         *
         * @var bool
         */
        public readonly bool $revoked;

        /**
         * As `skip` of a `ReadException`.
         *
         * @var \Iggy\PollingStrategy|null
         */
        public readonly ?\Iggy\PollingStrategy $skip;

        /**
         * The stream of that topic, which can be a shadow stream. Null when `origin` is null.
         *
         * @var string|null
         */
        public readonly ?string $stream;

        public function __construct() {}
    }

    class IggyException extends \Exception {
        public function __construct() {}
    }

    class NotFoundException extends \Iggy\Exception\IggyException {
        public function __construct() {}
    }

    class PendingOperationException extends \Iggy\Exception\IggyException {
        public readonly string $kind;

        /**
         * Exact unsigned 64-bit operation ID, represented as a decimal string.
         *
         * @var string
         */
        public readonly string $operation_id;

        public readonly ?int $partition_id;

        public function __construct() {}
    }

    /**
     * A failed read of a `PartitionReader` or a Consumer. The reader stays usable and retries by
     * itself.
     *
     * The code is the code of the error, and the previous exception is the error itself, typed as
     * any other call would throw it, for example a `PendingOperationException`.
     */
    class ReadException extends \Iggy\Exception\IggyException {
        /**
         * The first potentially missing offset when a partition left or stopped before recovery, or
         * null if unknown.
         *
         * @var int|null
         */
        public readonly ?int $first_missing;

        /**
         * Whether the reader stopped the partition after six refusals in a row that a retry does
         * not change, such as Unauthorized (41), or after one `TieredReadFailed` (96). A seek of the
         * partition reads it again.
         *
         * @var bool
         */
        public readonly bool $is_lasting_refusal;

        /**
         * The inclusive range `[first, last]` skipped by this reader after a lost poll, or Null for other errors. `FetchProgressUncertain` (14010) can cover offsets lost to retention, a refusal or another member's progress. If `revoked` is also true, the lost poll committed these offsets before a rebalance moved the partition. No member delivers them automatically. Read again without seeking so the reader can return any retained batch and then any error that stopped the partition.
         *
         * @var array|null
         */
        public readonly ?array $lost;

        /**
         * The partition of the error, or null for an error of the whole reader.
         *
         * @var int|null
         */
        public readonly ?int $partition_id;

        /**
         * True if the unresolved read belongs to an assignment that ended. Resume consumption
         * without abandoning or seeking, even if the partition has returned.
         *
         * @var bool
         */
        public readonly bool $revoked;

        /**
         * For a message that does not decode: the continuation after it. The reader reads the
         * message again until a seek of its partition to this continuation skips it. Null for
         * every other error.
         *
         * @var \Iggy\PollingStrategy|null
         */
        public readonly ?\Iggy\PollingStrategy $skip;

        public function __construct() {}
    }

    class TransientException extends \Iggy\Exception\IggyException {
        public function __construct() {}
    }
}
