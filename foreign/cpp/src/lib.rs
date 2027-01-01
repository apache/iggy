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

//! Rust implementation of the Apache Iggy C++ bridge.

#![expect(
    clippy::struct_field_names,
    clippy::vec_box,
    clippy::too_many_arguments,
    clippy::unnecessary_box_returns,
    reason = "the C++ API owns opaque Rust objects in boxes and fixes these method signatures"
)]

mod batch;
mod client;
mod cluster;
use cluster::{
    JoinGrantSecret, derive_join_grant_verifier, derive_join_grant_verifier_from_secret,
    generate_cluster_request_id, generate_join_grant_secret,
};
mod consumer;
mod geo_consumer;
mod identifier;
mod messages;
mod pending_poll;
mod producer;
mod reader;
mod type_conversion;

#[cfg(feature = "test-util")]
use batch::send_payload_buffer_allocations;
use batch::{SendPayloadBuffer, max_payload_size, new_send_payload_buffer, validate_payload_size};
use client::{
    Client, decode_metadata_change_record, decode_metadata_changes, decode_metadata_current_item,
    delete_connection as delete_client, encode_metadata_changes_query, encryption_key_fingerprint,
    encryption_key_fingerprint_base64, from_connection_string, new_connection,
    parse_metadata_change_cursor, parse_metadata_current_page_token,
    validate_metadata_changes_query,
};
use consumer::IggyConsumer;
use geo_consumer::{GeoConsumer, GeoOrigin};
use messages::{
    Checkpoint, Continuation, GeoReceivedMessageHandle, PolledBatch, ReceivedMessageHandle,
    copy_bytes, default_poll_options, make_message,
};
use pending_poll::PendingPoll;
use producer::Producer;
use reader::PartitionReader;
use std::sync::LazyLock;

#[expect(
    clippy::expect_used,
    reason = "bridge calls require a working process-wide Tokio runtime"
)]
static RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to initialize the C++ client runtime")
});

#[allow(
    unsafe_code,
    clippy::allow_attributes,
    reason = "CXX generates unsafe ABI shims and its bridge parser does not accept expect"
)]
#[cxx::bridge(namespace = "iggy::ffi")]
mod ffi {
    /// Local to one call. Read after a bridge exception; IDs remain exact u64 values.
    #[derive(Default)]
    struct ErrorInfo {
        code: u32,
        kind: String,
        has_operation_id: bool,
        operation_id: u64,
        /// The partition that a `partition_lane_blocked` error names.
        has_blocked_partition_id: bool,
        blocked_partition_id: u32,
    }

    struct Identifier {
        kind: String,
        length: u8,
        value: Vec<u8>,
    }

    struct Topic {
        id: u32,
        created_at: u64,
        name: String,
        size_bytes: u64,
        message_expiry: u64,
        compression_algorithm: String,
        max_topic_size: u64,
        topic_type: TopicType,
        /// False on a normal topic, which has no geo mode.
        has_geo_mode: bool,
        geo_mode: GeoMode,
        /// Each one unset on a normal topic.
        geo_durations: GeoTopicDurations,
        read_cache: TopicReadCache,
        messages_count: u64,
        partitions_count: u32,
        /// Options the creating client set explicitly. Carried as
        /// `HeaderEntry` because options ride the user-headers codec: the same
        /// TLV a message's `user_headers` uses, with string keys.
        options: Vec<HeaderEntry>,
        /// Options admission resolved for the keys the client left unset. These
        /// would have resolved differently under another server config.
        derived_options: Vec<HeaderEntry>,
    }

    /// Partition incarnation and consumer-group owner. Checkpoints and
    /// continuations keep the context of their batch privately, so a delayed
    /// commit or read fails instead of landing on a recreated partition or
    /// under a newer owner.
    struct PartitionContext {
        incarnation: u64,
        owner_generation: u64,
        metadata_op: u64,
    }

    struct Partition {
        id: u32,
        created_at: u64,
        segments_count: u32,
        current_offset: u64,
        size_bytes: u64,
        messages_count: u64,
        /// The owner generation is zero: topic details belong to no consumer
        /// group.
        context: PartitionContext,
        /// Node ids that store the partition, in member order.
        members: Vec<u8>,
        /// Members the partition's primary last reported in sync and that are
        /// up. Empty until the primary first reports.
        in_sync_members: Vec<u8>,
    }

    struct TopicDetails {
        id: u32,
        created_at: u64,
        name: String,
        size_bytes: u64,
        message_expiry: u64,
        compression_algorithm: String,
        max_topic_size: u64,
        topic_type: TopicType,
        /// See [`Topic::has_geo_mode`].
        has_geo_mode: bool,
        geo_mode: GeoMode,
        /// See [`Topic::geo_durations`].
        geo_durations: GeoTopicDurations,
        read_cache: TopicReadCache,
        messages_count: u64,
        partitions_count: u32,
        partitions: Vec<Partition>,
        /// See [`Topic::options`].
        options: Vec<HeaderEntry>,
        /// See [`Topic::derived_options`].
        derived_options: Vec<HeaderEntry>,
    }

    struct Stream {
        id: u32,
        created_at: u64,
        name: String,
        size_bytes: u64,
        messages_count: u64,
        topics_count: u32,
        /// Options the creating client set explicitly. Key material is never
        /// returned.
        options: Vec<HeaderEntry>,
        /// Options the server filled in, including the read-only encryption
        /// projections.
        derived_options: Vec<HeaderEntry>,
        has_encryption_key_source: bool,
        encryption_key_source: StreamEncryptionSource,
        has_encryption_key_fingerprint: bool,
        encryption_key_fingerprint: String,
        /// One per server key that wraps the stream's key, empty for a
        /// plaintext stream.
        encryption_kek_fingerprints: Vec<String>,
        /// True only on a shadow stream, the stream that serves the geo topics
        /// of another datacenter.
        has_shadow_origin: bool,
        shadow_origin: String,
    }

    /// Who chose a stream's at-rest data key.
    #[repr(u8)]
    enum StreamEncryptionSource {
        None = 0,
        Stream = 1,
        Server = 2,
    }

    /// What a topic is, fixed at creation.
    #[repr(u8)]
    enum TopicType {
        Normal = 0,
        Geo = 1,
    }

    /// How a geo topic writes its messages, fixed at creation.
    #[repr(u8)]
    enum GeoMode {
        Geo = 0,
        GeoTiered = 1,
        GeoLink = 2,
    }

    /// The durations of a geo topic in microseconds, each overriding the
    /// server setting of the same name on every node. A `has_` flag is false
    /// when the topic leaves its duration to that setting. Zero is a value.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    struct GeoTopicDurations {
        has_fresh_upload_interval: bool,
        fresh_upload_interval_micros: u64,
        has_consumer_offset_upload_interval: bool,
        consumer_offset_upload_interval_micros: u64,
        has_positions_publish_interval: bool,
        positions_publish_interval_micros: u64,
        has_tombstone_grace: bool,
        tombstone_grace_micros: u64,
        has_positions_resume_timeout: bool,
        positions_resume_timeout_micros: u64,
        has_long_term_rewrite_max_interval: bool,
        long_term_rewrite_max_interval_micros: u64,
    }

    /// The read cache settings of a topic in bytes, each overriding the
    /// `[tiered_storage]` server setting of the same name on every node. A
    /// `has_` flag is false when the topic leaves its setting to that node
    /// setting. Zero is a value that turns the setting off.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    struct TopicReadCache {
        has_read_cache_size: bool,
        read_cache_size: u64,
        has_read_ahead: bool,
        read_ahead: u64,
    }

    #[repr(u8)]
    enum HeaderKind {
        Raw = 1,
        String = 2,
        Bool = 3,
        Int8 = 4,
        Int16 = 5,
        Int32 = 6,
        Int64 = 7,
        Int128 = 8,
        Uint8 = 9,
        Uint16 = 10,
        Uint32 = 11,
        Uint64 = 12,
        Uint128 = 13,
        Float32 = 14,
        Float64 = 15,
    }

    struct HeaderField {
        kind: u8,
        value: Vec<u8>,
    }

    struct HeaderEntry {
        key: HeaderField,
        value: HeaderField,
    }

    /// One key of a resource's option catalog, as served by
    /// `describe_options`.
    ///
    /// This is the discovery surface for the keys a create or an update takes.
    /// A key outside the server catalog is refused, and the binary transports
    /// carry back only an error code, so nothing in the rejection names the
    /// keys that would have worked.
    struct OptionSpec {
        key: String,
        /// Wire kind code the value is encoded under, the same encoding
        /// [`HeaderField::kind`] carries.
        kind: u8,
        /// The default in `kind`'s encoding. Empty when the key has no default.
        default_value: Vec<u8>,
        description: String,
        updatable: bool,
        resettable: bool,
        /// Write-only: accepted at create, never returned.
        secret: bool,
        /// Computed by the server and returned on reads, never accepted.
        read_only: bool,
        /// A node that does not understand the key refuses to serve the
        /// resource.
        critical: bool,
    }

    struct IggyMessageToSend {
        id_lo: u64,
        id_hi: u64,
        payload: Vec<u8>,
        user_headers: Vec<HeaderEntry>,
    }

    /// Flat metadata for one message in a contiguous C++ send batch.
    #[derive(Clone, Copy, Default)]
    struct FlatMessageMeta {
        id_lo: u64,
        id_hi: u64,
        payload_offset: usize,
        payload_len: usize,
        headers_offset: usize,
        headers_count: usize,
    }

    /// Flat metadata for one user header entry in a contiguous C++ send batch.
    #[derive(Clone, Copy, Default)]
    struct FlatHeaderMeta {
        key_kind: u8,
        key_offset: usize,
        key_len: usize,
        value_kind: u8,
        value_offset: usize,
        value_len: usize,
    }

    /// Plain header fields of one polled message; payload bytes stay zero-copy in Rust.
    #[derive(Clone, Copy, Default)]
    struct PolledMessageHeader {
        checksum: u64,
        id_lo: u64,
        id_hi: u64,
        offset: u64,
        timestamp: u64,
        origin_timestamp: u64,
        user_headers_length: u32,
        payload_length: u32,
        reserved: u64,
    }

    /// Metadata populated inline by `IggyConsumer::next` to avoid extra per-message FFI calls.
    #[derive(Clone, Copy, Default)]
    struct ReceivedMessageInfo {
        present: bool,
        partition_id: u32,
        current_offset: u64,
        header: PolledMessageHeader,
    }

    /// When the offsets of the messages that a read returns are stored.
    #[repr(u8)]
    enum CommitPolicy {
        /// Nothing is stored. The caller commits checkpoints. The default.
        Manual = 0,
        /// The server stores the offset of the last message of each read as
        /// part of the read, in one round trip. While the primary stays up a
        /// message is delivered at most once. A failover before the store
        /// replicates can deliver the last batch again.
        OnRead = 1,
        /// The reader stores the latest counted position, as the `auto_`
        /// fields of `PollOptions` say. A one-shot poll refuses it with
        /// `InvalidConfiguration` (12), as it has nothing to count.
        Auto = 2,
    }

    /// The event on which `CommitPolicy::Auto` also stores.
    #[repr(u8)]
    enum CommitEvery {
        /// Each counted message, or each counted batch of a reader.
        Message = 0,
        /// `auto_every_messages` counted messages of a partition since its
        /// last store.
        Messages = 1,
        /// The last message of each batch.
        Batch = 2,
    }

    /// When a message counts for `CommitPolicy::Auto`.
    #[repr(u8)]
    enum CommitAfter {
        /// When the caller asks for the next batch or closes the reader.
        Processing = 0,
        /// When the batch is handed over.
        Delivery = 1,
        /// Only when the caller marks its checkpoint.
        Marked = 2,
    }

    /// The limits of one read and when its offsets are stored. A read is a
    /// poll of one partition, or a fetch that a reader sends for several
    /// partitions of one primary, which applies `count`, `min_count` and
    /// `max_bytes` to all of them together. `default_poll_options` returns
    /// the defaults, whose `auto_` fields hold the defaults of
    /// `CommitPolicy::Auto`: every 10,000 messages or 5 s, after
    /// processing. The `auto_` fields count only with `CommitPolicy::Auto`,
    /// which needs an interval or an event.
    #[derive(Clone, Copy)]
    struct PollOptions {
        /// Most messages in one read, over all partitions of a fetch. Default 1000.
        count: u32,
        /// Zero answers at once. At most 600 s.
        max_wait_micros: u64,
        /// At least 1 and at most `count`, over all partitions of a fetch. Default 1.
        min_count: u32,
        /// Default 1 MiB, over all partitions of a fetch.
        max_bytes: u32,
        /// Default `CommitPolicy::Manual`.
        commit: CommitPolicy,
        /// Store the latest counted position at this interval, when it
        /// moved. Not zero.
        has_auto_interval: bool,
        auto_interval_micros: u64,
        /// Also store it on this event.
        has_auto_every: bool,
        auto_every: CommitEvery,
        /// The count of `CommitEvery::Messages`. Not zero.
        auto_every_messages: u32,
        auto_after: CommitAfter,
    }

    /// Where a read starts. `kind` is offset, timestamp, first, last or
    /// next, and `value` is the offset or the timestamp. To read on after a
    /// batch, pass its `Continuation` instead.
    struct PollingStrategy {
        kind: String,
        value: u64,
    }

    /// The settings of a reader. A setting whose `has_` flag is false keeps
    /// its default, so a zero-initialized value gives the default reader.
    struct ReaderOptions {
        /// The partitions of a standalone consumer, which requires them. Empty
        /// for a consumer group, which reads the assignment of its member.
        partitions: Vec<u32>,
        /// The start of a partition without a position. Default next.
        has_start: bool,
        start: PollingStrategy,
        /// The options of each request. Default: the poll defaults with a
        /// five-second wait.
        has_poll_options: bool,
        poll_options: PollOptions,
        /// The encoded bytes of the requests in flight and the queued
        /// batches. Default 16 MiB, raised to at least 32 full batches.
        has_prefetch_bytes: bool,
        prefetch_bytes: u32,
        /// The messages of the requests in flight and the queued batches.
        /// Default 16,000, raised to at least 32 full batches.
        has_prefetch_messages: bool,
        prefetch_messages: u32,
    }

    /// The settings of a consumer. A setting whose `has_` flag is false keeps
    /// its default, so a zero-initialized value gives the default consumer.
    struct ConsumerOptions {
        /// The partitions of a standalone consumer, which requires them. A
        /// consumer group reads the assignment of its member and ignores them.
        partitions: Vec<u32>,
        /// The start of a partition without a stored offset. Default next.
        has_start: bool,
        start: PollingStrategy,
        /// The options of each request. Default: the poll defaults with a
        /// five-second wait.
        has_poll_options: bool,
        poll_options: PollOptions,
        has_prefetch_bytes: bool,
        prefetch_bytes: u32,
        has_prefetch_messages: bool,
        prefetch_messages: u32,
        /// Hands over again the messages that a seek back reads twice.
        allow_replay: bool,
        /// A group consumer joins only a group that exists, also when it joins
        /// again after a session loss, and creates none. A group that the
        /// lookup before the join does not find fails with
        /// `ConsumerGroupNameNotFound` (5003), and a group that is deleted
        /// between that lookup and the join fails with `ConsumerGroupIdNotFound`
        /// (5000). Over HTTP a group consumer fails with `FeatureUnavailable` (5)
        /// either way. A standalone consumer ignores it.
        do_not_create_group: bool,
    }

    /// The topics of a geo topic that a geo consumer reads.
    #[derive(Debug)]
    enum GeoSources {
        /// The topic in this cluster and each of its shadow topics.
        Both,
        LocalOnly,
        ShadowsOnly,
    }

    /// The settings of a geo consumer that an ordinary consumer does not have.
    /// A zero-initialized value gives the defaults.
    struct GeoConsumerOptions {
        sources: GeoSources,
        /// How often the consumer looks for shadow topics that appeared or went
        /// away. Default five seconds.
        has_discovery_interval: bool,
        discovery_interval_micros: u64,
    }

    /// Local to one `next` call of a reader. Read after a bridge exception.
    #[derive(Default)]
    struct ReadErrorInfo {
        error: ErrorInfo,
        /// False for an error of the whole reader.
        has_partition_id: bool,
        partition_id: u32,
        /// For a message that does not decode: one continuation after it. The
        /// reader reads the message again until a `seek` of its partition to
        /// this continuation passes it. The messages before it arrive in a
        /// batch first. Empty for every other error: cxx has no `Option`, and
        /// a `Box` is never empty.
        // A `rust::Vec` holds an opaque Rust type only behind a `Box`.
        skip: Vec<Box<Continuation>>,
        /// True for a gap of offsets this reader skipped after a lost read and
        /// could not deliver (which can include offsets committed by the lost
        /// read or processed by another group member after an owner change).
        /// The error is then `fetch_progress_uncertain`.
        has_lost: bool,
        /// The first and last offset of those messages.
        lost_first: u64,
        lost_last: u64,
        /// True for an unresolved read from an assignment that ended.
        revoked: bool,
        /// The first potentially missing offset, when known.
        has_first_missing: bool,
        first_missing: u64,
        /// True when the reader stopped the partition after refusals in a row
        /// that a retry does not change. Only a `seek` reads it again.
        lasting_refusal: bool,
    }

    /// Local to one `next` call of a geo consumer. Read after a bridge
    /// exception.
    #[derive(Default)]
    struct GeoReadErrorInfo {
        read: ReadErrorInfo,
        /// The origin of the topic of the error. Empty for an error of the
        /// search for shadow topics: cxx has no `Option`, and a `Box` is never
        /// empty.
        origin: Vec<Box<GeoOrigin>>,
        /// The stream of that topic. Empty when `origin` is empty.
        stream: String,
    }

    /// Commit confirmation for one partition written by `send_messages`.
    struct SendMessagesConfirmation {
        stream_id: u32,
        topic_id: u32,
        partition_id: u32,
        /// Offset assigned to the first message of the batch in this partition.
        ///
        /// Sends are at-least-once: an earlier retry may already have committed
        /// the same batch at a lower offset, so this never identifies a batch
        /// uniquely.
        ///
        /// Confirmation follows VSR quorum commit. Persisted message durability
        /// also requires recoverable stable-storage copies on the quorum.
        base_offset: u64,
    }

    /// Reply to `send_messages`.
    struct SendMessagesResponse {
        /// One entry per partition the batch was written to. Empty whenever the
        /// server reports no offsets, which is every send against the legacy
        /// server, so call `empty()` before indexing.
        confirmations: Vec<SendMessagesConfirmation>,
    }

    struct StreamDetails {
        id: u32,
        created_at: u64,
        name: String,
        size_bytes: u64,
        messages_count: u64,
        topics_count: u32,
        topics: Vec<Topic>,
        /// See [`Stream::options`].
        options: Vec<HeaderEntry>,
        /// See [`Stream::derived_options`].
        derived_options: Vec<HeaderEntry>,
        has_encryption_key_source: bool,
        encryption_key_source: StreamEncryptionSource,
        has_encryption_key_fingerprint: bool,
        encryption_key_fingerprint: String,
        encryption_kek_fingerprints: Vec<String>,
        /// See [`Stream::has_shadow_origin`].
        has_shadow_origin: bool,
        shadow_origin: String,
    }

    struct ConsumerGroupMember {
        id: u32,
        partitions_count: u32,
        partitions: Vec<u32>,
    }

    struct ConsumerGroupDetails {
        id: u32,
        name: String,
        partitions_count: u32,
        members_count: u32,
        members: Vec<ConsumerGroupMember>,
    }

    struct ConsumerGroup {
        id: u32,
        name: String,
        partitions_count: u32,
        members_count: u32,
    }

    struct ConsumerGroupInfo {
        stream_id: u32,
        topic_id: u32,
        group_id: u32,
    }

    struct ConsumerOffsetInfo {
        partition_id: u32,
        current_offset: u64,
        stored_offset: u64,
    }

    /// Kind of the consumer a poll or a consumer-offset call names.
    #[repr(u8)]
    enum ConsumerKind {
        Consumer = 1,
        ConsumerGroup = 2,
    }

    /// The consumer a poll or a consumer-offset call names. It carries both the
    /// kind and the identifier the server keys the stored offset on. Individual
    /// consumers sharing one identifier share an offset on each partition. When
    /// polling one partition with `Next` and `OnRead`, they advance the shared
    /// offset as they read, so successive polls read successive batches. Failover
    /// before offset replication can repeat a batch. Consumer-group members can
    /// poll only partitions assigned to them.
    struct Consumer {
        kind: ConsumerKind,
        id: Identifier,
    }

    struct ClientInfo {
        client_id: u32,
        has_user_id: bool,
        user_id: u32,
        address: String,
        transport: String,
        consumer_groups_count: u32,
    }

    struct ClientInfoDetails {
        client_id: u32,
        has_user_id: bool,
        user_id: u32,
        address: String,
        transport: String,
        consumer_groups_count: u32,
        consumer_groups: Vec<ConsumerGroupInfo>,
    }

    struct CacheMetricEntry {
        stream_id: u32,
        topic_id: u32,
        partition_id: u32,
        hits: u64,
        misses: u64,
        hit_ratio: f32,
    }

    struct Stats {
        process_id: u32,
        cpu_usage: f32,
        total_cpu_usage: f32,
        memory_usage: u64,
        total_memory: u64,
        available_memory: u64,
        run_time_micros: u64,
        start_time_epoch_micros: u64,
        read_bytes: u64,
        written_bytes: u64,
        messages_size_bytes: u64,
        streams_count: u32,
        topics_count: u32,
        partitions_count: u32,
        segments_count: u32,
        messages_count: u64,
        clients_count: u32,
        consumer_groups_count: u32,
        hostname: String,
        os_name: String,
        os_version: String,
        kernel_version: String,
        iggy_server_version: String,
        // `iggy_server_semver` is only meaningful when this flag is true.
        has_server_semver: bool,
        // Uses `0` when the Rust `Option<u32>` is absent; check `has_server_semver`
        // before reading this field.
        iggy_server_semver: u32,
        cache_metrics: Vec<CacheMetricEntry>,
        threads_count: u32,
        free_disk_space: u64,
        total_disk_space: u64,
        // `0` when the server cannot count its open file descriptors.
        open_files_count: u64,
        // `0` when the server cannot read its soft `RLIMIT_NOFILE`.
        open_files_limit: u64,
    }

    struct TransportEndpoints {
        tcp: u16,
        quic: u16,
        http: u16,
        websocket: u16,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterObserverRole {
        Unknown,
        Primary,
        Backup,
        Learner,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterReachability {
        Unknown,
        Reachable,
        Unreachable,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterActivationBlockerReason {
        Readiness,
        DurableCrossing,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterPlacementPhase {
        AwaitingMetadataMembership,
        Moving,
        Completed,
        Cancelled,
        Maintaining,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterOperationChoice {
        Cancel,
        Wait,
        AddNode,
        RestoreNode,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterGroupMovePhase {
        Planned,
        Staging,
        CutCommitted,
        Confirmed,
        Completed,
        Abandoned,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterStoreBlockerReason {
        UnverifiedRoot,
        UnreadableSegment,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterOperationBlocker {
        None,
        AwaitingJoiner,
        Expired,
        NoEligibleDestination,
        FailureBudget,
        GroupBusy,
        AwaitingMetadataMembership,
        AwaitingMoves,
        StorageUnknown,
        HistoryFull,
        PrimaryDuties,
        UnavailableVoter,
        RackLoss,
        UniqueRepairSource,
        StoreDuty,
        ConfigurationEpochExhausted,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterMemberIntent {
        Voter,
        Learner,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterCommittedRole {
        None,
        Voter,
        Learner,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterNodeStopKind {
        Removed,
        Assessed,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterOperationKind {
        Admission,
        PartitionMove,
        Evacuation,
        Redistribution,
        Replacement,
        Maintenance,
        MetadataMembership,
        ReleaseActivation,
        Unknown,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterOperationState {
        Pending,
        Bound,
        Cancelled,
        Expired,
        InProgress,
        Completed,
        Abandoned,
    }

    #[derive(Debug)]
    #[repr(u8)]
    enum ClusterSelectorKind {
        Active,
        Operation,
        Request,
    }

    struct ClusterNodeEndpoint {
        name: String,
        ip: String,
        tcp: u16,
        quic: u16,
        http: u16,
        websocket: u16,
        replica: u16,
    }

    struct ClusterObservation {
        observer: u8,
        observer_role: ClusterObserverRole,
        metadata_view: u32,
        configuration_epoch: u64,
        served_at: u64,
    }

    struct MemberObservation {
        reachability: ClusterReachability,
        ready: bool,
        answer_age: Vec<u64>,
    }

    struct ClusterMember {
        node_id: u8,
        endpoint: ClusterNodeEndpoint,
        rack: Vec<String>,
        intent: ClusterMemberIntent,
        committed_role: ClusterCommittedRole,
        storage_incarnation: String,
        observation: MemberObservation,
    }

    struct ClusterMemberPage {
        items: Vec<ClusterMember>,
        next: Vec<String>,
    }

    struct ClusterMembers {
        cluster_id: String,
        revision: u64,
        observation: ClusterObservation,
        active_operation: Vec<u64>,
        members: ClusterMemberPage,
    }

    struct ClusterActivationBlocker {
        reason: ClusterActivationBlockerReason,
        namespace_id: u64,
        incarnation: u64,
        configuration_epoch: u64,
        node_id: u8,
        storage_incarnation: String,
    }

    struct ClusterActivationStatus {
        source_level: u32,
        target_level: u32,
        groups_total: u64,
        groups_crossed: u64,
        used_entries: u64,
        reserved_entries: u64,
        remaining_entries: u64,
        used_bytes: u64,
        reserved_bytes: u64,
        remaining_bytes: u64,
        blocker: Vec<ClusterActivationBlocker>,
    }

    struct ClusterNodeStop {
        kind: ClusterNodeStopKind,
        node_id: u8,
        incarnation: String,
        decided_op: u64,
        safe: bool,
        primaries: u32,
        revision: u64,
    }

    struct ClusterPlacementStatus {
        phase: ClusterPlacementPhase,
        operation_revision: u64,
        subject_nodes: Vec<u8>,
        awaiting_voters: Vec<u8>,
        groups_remaining: u64,
        moves_in_flight: u32,
        moves_started: u64,
        moves_completed: u64,
        moves_abandoned: u64,
        last_progress_op: u64,
        blocked_group: Vec<u64>,
        blocked_node: Vec<u8>,
        choices: Vec<ClusterOperationChoice>,
        cancellable: bool,
        stop: Vec<ClusterNodeStop>,
    }

    struct ClusterMetadataTransition {
        phase: ClusterGroupMovePhase,
        target_epoch: u64,
        source_voters: Vec<u8>,
        target_voters: Vec<u8>,
        primary_node: u8,
        staged_nodes: Vec<u8>,
        cut_op: u64,
        confirm_op: u64,
    }

    struct ClusterStoreBlocker {
        node: u8,
        reason: ClusterStoreBlockerReason,
        start_offset: Vec<u64>,
    }

    struct ClusterGroupMovement {
        phase: ClusterGroupMovePhase,
        operation_id: u64,
        target_epoch: u64,
        target_nodes: Vec<u8>,
        primary_node: Vec<u8>,
        cut_op: u64,
        confirm_op: u64,
        witnesses_needed: u8,
        witnesses_present: Vec<u8>,
        missing_nodes: Vec<u8>,
        released_nodes: Vec<u8>,
        store_blocker: Vec<ClusterStoreBlocker>,
    }

    struct ClusterGroupActivation {
        barrier_op: u64,
        crossed: bool,
    }

    struct ClusterGroupProgress {
        namespace_id: u64,
        created_revision: u64,
        view: u32,
        commit: u64,
        age: u64,
        stale: bool,
        movement: Vec<ClusterGroupMovement>,
        activation: Vec<ClusterGroupActivation>,
    }

    struct ClusterGroupPage {
        items: Vec<ClusterGroupProgress>,
        next: Vec<String>,
    }

    struct ClusterOperation {
        operation_id: u64,
        request_id: String,
        kind: ClusterOperationKind,
        state: ClusterOperationState,
        revision: u64,
        node_id: u8,
        created_at: u64,
        expires_at: u64,
        updated_op: u64,
        bound_incarnation: String,
        blocker: ClusterOperationBlocker,
        observation: ClusterObservation,
        placement: Vec<ClusterPlacementStatus>,
        metadata: Vec<ClusterMetadataTransition>,
        activation: Vec<ClusterActivationStatus>,
        groups: ClusterGroupPage,
    }

    struct ClusterMutation {
        operation_id: u64,
        revision: u64,
        node_id: u8,
        existing: bool,
    }

    struct ClusterOperationSelector {
        kind: ClusterSelectorKind,
        operation_id: u64,
        request_id: String,
    }

    struct AdmitClusterNode {
        request_id: String,
        expected_revision: u64,
        // An empty vector omits the slot. A present slot has exactly one entry.
        requested_slot: Vec<u8>,
        endpoint: ClusterNodeEndpoint,
        // An empty vector omits the rack. A present rack has exactly one entry.
        rack: Vec<String>,
        grant_verifier: String,
        expires_at: u64,
    }

    struct CancelClusterOperation {
        request_id: String,
        expected_revision: u64,
        operation_id: u64,
    }

    struct MoveClusterPartition {
        request_id: String,
        expected_revision: u64,
        stream_id: u32,
        topic_id: u32,
        partition_id: u32,
        target_nodes: Vec<u8>,
        primary_node: u8,
    }

    struct EvacuateClusterNode {
        request_id: String,
        expected_revision: u64,
        node_id: u8,
    }

    struct RedistributeClusterNodes {
        request_id: String,
        expected_revision: u64,
        node_ids: Vec<u8>,
    }

    struct ReplaceClusterNode {
        request_id: String,
        expected_revision: u64,
        node_id: u8,
        spare_node_id: u8,
    }

    struct MaintainClusterNode {
        request_id: String,
        expected_revision: u64,
        node_id: u8,
    }

    struct PromoteMetadataVoters {
        request_id: String,
        expected_revision: u64,
        nodes: Vec<u8>,
        primary_node: u8,
    }

    struct RemoveMetadataVoter {
        request_id: String,
        expected_revision: u64,
        node: u8,
        primary_node: u8,
    }

    struct ActivateRelease {
        request_id: String,
        expected_revision: u64,
        source_level: u32,
        target_level: u32,
    }

    struct ClusterNode {
        replica_id: u8,
        name: String,
        ip: String,
        endpoints: TransportEndpoints,
        role: String,
        status: String,
    }

    struct ClusterMetadata {
        name: String,
        nodes: Vec<ClusterNode>,
    }

    /// What tells one cluster apart from every other one, as the node of the
    /// connection reports it.
    #[derive(Debug, PartialEq, Eq)]
    struct ClusterIdentity {
        /// `cluster.name` of the answering node.
        name: String,
        /// False when the node sets no `geo.origin`, and `geo_origin` is then
        /// empty.
        has_geo_origin: bool,
        geo_origin: String,
        /// False until the first metadata operation of the cluster committed,
        /// and both halves are then zero.
        has_cluster_uid: bool,
        /// Low and high 64 bits of the cluster uid. Its text form is the high
        /// half then the low half, each as 16 lowercase hex characters.
        cluster_uid_lo: u64,
        cluster_uid_hi: u64,
    }

    /// The transport of a client and the address of the metadata primary that
    /// it knows.
    struct ConnectionInfo {
        /// tcp, quic, http or ws.
        protocol: String,
        /// The endpoint of the metadata primary as soon as a cluster roster
        /// names it, also before the client has an open link to that node.
        /// Before that the endpoint of the first link that answered `connect`,
        /// and without one the configured address. Over HTTP, the URL of the
        /// API.
        server_address: String,
    }

    struct GlobalPermissions {
        manage_servers: bool,
        read_servers: bool,
        manage_users: bool,
        read_users: bool,
        manage_streams: bool,
        read_streams: bool,
        manage_topics: bool,
        read_topics: bool,
        poll_messages: bool,
        send_messages: bool,
    }

    struct TopicPermissions {
        manage_topic: bool,
        read_topic: bool,
        poll_messages: bool,
        send_messages: bool,
    }

    struct TopicPermissionEntry {
        topic_id: u32,
        permissions: TopicPermissions,
    }

    struct StreamPermissions {
        manage_stream: bool,
        read_stream: bool,
        manage_topics: bool,
        read_topics: bool,
        poll_messages: bool,
        send_messages: bool,
        topics: Vec<TopicPermissionEntry>,
    }

    struct StreamPermissionEntry {
        stream_id: u32,
        permissions: StreamPermissions,
    }

    struct Permissions {
        global: GlobalPermissions,
        streams: Vec<StreamPermissionEntry>,
    }

    #[repr(u8)]
    enum UserStatus {
        Active = 1,
        Inactive = 2,
    }

    struct UserInfo {
        id: u32,
        created_at: u64,
        status: UserStatus,
        username: String,
        options: Vec<HeaderEntry>,
        derived_options: Vec<HeaderEntry>,
    }

    struct UserInfoDetails {
        id: u32,
        created_at: u64,
        status: UserStatus,
        username: String,
        has_permissions: bool,
        permissions: Permissions,
        options: Vec<HeaderEntry>,
        derived_options: Vec<HeaderEntry>,
    }

    struct PersonalAccessTokenInfo {
        name: String,
        has_expiry: bool,
        expiry: u64,
    }

    struct LoginInfo {
        user_id: u32,
        has_access_token: bool,
        access_token: String,
        access_token_expiry: u64,
    }

    #[repr(u8)]
    enum AutoLoginKind {
        Disabled = 0,
        UsernamePassword,
        PersonalAccessToken,
    }

    struct IggyClientConfig {
        server_address: String,
        auto_login_kind: AutoLoginKind,
        username: String,
        password: String,
        personal_access_token: String,
        has_reconnection_max_retries: bool,
        reconnection_max_retries: u32,
        has_reconnection_interval: bool,
        reconnection_interval_micros: u64,
        has_reestablish_after: bool,
        reestablish_after_micros: u64,
        tls_enabled: bool,
        tls_domain: String,
        tls_ca_file: String,
        has_tls_validate_certificate: bool,
        tls_validate_certificate: bool,
        no_delay: bool,
        client_rack: String,
        has_pending_operations: bool,
        pending_max_operations: u64,
        pending_max_bytes: u64,
    }

    #[derive(Default)]
    struct TopicCreateOptions {
        has_partitions_count: bool,
        partitions_count: u32,
        has_compression_algorithm: bool,
        compression_algorithm: String,
        has_message_expiry: bool,
        message_expiry_kind: String,
        message_expiry_value: u64,
        has_max_topic_size: bool,
        max_topic_size: String,
        has_segment_size: bool,
        segment_size: u64,
        has_durability: bool,
        durability: String,
        has_consumer_offset_durability: bool,
        consumer_offset_durability: String,
        has_messages_required_to_save: bool,
        messages_required_to_save: u32,
        has_size_of_messages_required_to_save: bool,
        size_of_messages_required_to_save: u64,
        has_preallocate_segments: bool,
        preallocate_segments: bool,
        has_replication_factor: bool,
        replication_factor: u32,
        has_segment_max_age: bool,
        segment_max_age_kind: String,
        segment_max_age_value: u64,
        has_tiered_storage: bool,
        tiered_storage: bool,
        has_local_retention_age: bool,
        local_retention_age_kind: String,
        local_retention_age_value: u64,
        has_local_retention_size: bool,
        local_retention_size: String,
        has_partition_resize_policy: bool,
        partition_resize_policy: String,
        has_topic_type: bool,
        topic_type: String,
        has_geo_mode: bool,
        geo_mode: String,
        geo_durations: GeoTopicDurations,
        read_cache: TopicReadCache,
        raw_options: Vec<HeaderEntry>,
    }

    /// Reset keys travel as catalog names and are validated against the
    /// scope's catalog before anything is sent. Raw reset names are left to
    /// the server.
    #[derive(Default)]
    struct TopicUpdateOptions {
        has_name: bool,
        name: String,
        has_message_expiry: bool,
        message_expiry_kind: String,
        message_expiry_value: u64,
        has_max_topic_size: bool,
        max_topic_size: String,
        has_tiered_storage: bool,
        tiered_storage: bool,
        has_local_retention_age: bool,
        local_retention_age_kind: String,
        local_retention_age_value: u64,
        has_local_retention_size: bool,
        local_retention_size: String,
        /// Set-only: a mode cannot be reset.
        has_geo_mode: bool,
        geo_mode: String,
        /// Set-only: none of the durations can be reset.
        geo_durations: GeoTopicDurations,
        /// Set-only, as the durations are.
        read_cache: TopicReadCache,
        reset: Vec<String>,
        raw_reset: Vec<String>,
        raw_options: Vec<HeaderEntry>,
    }

    /// The key is either 32 raw bytes or their canonical padded base64, never
    /// both. An invalid key is refused before anything is sent.
    struct StreamCreateOptions {
        has_encryption_key: bool,
        encryption_key: Vec<u8>,
        has_encryption_key_base64: bool,
        encryption_key_base64: String,
        raw_options: Vec<HeaderEntry>,
    }

    struct StreamUpdateOptions {
        has_name: bool,
        name: String,
        reset: Vec<String>,
        raw_reset: Vec<String>,
        raw_options: Vec<HeaderEntry>,
    }

    struct UserCreateOptions {
        raw_options: Vec<HeaderEntry>,
    }

    struct UserUpdateOptions {
        has_username: bool,
        username: String,
        has_status: bool,
        status: UserStatus,
        reset: Vec<String>,
        raw_reset: Vec<String>,
        raw_options: Vec<HeaderEntry>,
    }

    /// Where a metadata change query starts. The values are the wire codes.
    #[repr(u8)]
    enum MetadataChangeStart {
        Earliest = 0,
        Latest = 1,
        After = 2,
        Current = 3,
    }

    /// Position of the last change record a caller consumed, with its `mc1_`
    /// text form.
    #[derive(Default)]
    struct MetadataChangeCursor {
        log_id_lo: u64,
        log_id_hi: u64,
        op: u64,
        checksum_lo: u64,
        checksum_hi: u64,
        ordinal: u32,
        text: String,
    }

    /// Continuation of a current state scan, with its `cs1_` text form.
    #[derive(Default)]
    struct MetadataCurrentPageToken {
        text: String,
        anchor: MetadataChangeCursor,
        required_head: u64,
        groups_mask: u8,
        last_group: u8,
        last_key: Vec<u8>,
    }

    /// A metadata change query. Cursor and page token travel as their text
    /// forms, an empty page token starts a current state scan.
    struct MetadataChangesQuery {
        start: MetadataChangeStart,
        cursor: String,
        page_token: String,
        groups: Vec<u8>,
        has_since: bool,
        since: u64,
        has_until: bool,
        until: u64,
        limit: u32,
    }

    /// Whether this build knows a record's or item's group and kind.
    #[repr(u8)]
    enum MetadataChangeForm {
        Known = 0,
        /// A binary body this build does not know, kept in `unknown_body`.
        Unknown = 1,
        /// A JSON object this build does not know, kept whole in `unknown_body`.
        UnknownJson = 2,
    }

    /// Every field a record or item body can carry. A body fills the fields
    /// its kind carries and leaves the rest at zero.
    struct MetadataChangeBody {
        stream_id: u32,
        stream_created_op: u64,
        topic_id: u32,
        topic_created_op: u64,
        group_id: u32,
        has_member_id: bool,
        member_id: u32,
        partition_id: u32,
        created_at: u64,
        /// The stream, topic, consumer group or token name, or the username.
        name: String,
        partitions_count: u32,
        consumer_groups_count: u32,
        members_count: u32,
        client_id_lo: u64,
        client_id_hi: u64,
        /// Removed ids of a partition count change, installed ids of a member.
        partition_ids: Vec<u32>,
        has_requested_op: bool,
        requested_op: u64,
        /// Wire code of a removal or permission change reason.
        reason: u8,
        user_id: u32,
        user_created_at: u64,
        status: UserStatus,
        has_permissions: bool,
        permissions: Permissions,
        /// False when the server holds option state this build cannot read.
        options_readable: bool,
        options: Vec<HeaderEntry>,
        derived_options: Vec<HeaderEntry>,
        has_expiry: bool,
        expiry: u64,
        session: u64,
        unknown_body: Vec<u8>,
    }

    /// One change record. `group` and `kind` are wire codes, the names of a
    /// JSON record this build does not know are in `group_name` and
    /// `kind_name`.
    struct MetadataChangeRecord {
        op: u64,
        ordinal: u32,
        checksum_lo: u64,
        checksum_hi: u64,
        timestamp: u64,
        has_actor_user_id: bool,
        actor_user_id: u32,
        form: MetadataChangeForm,
        group: u8,
        kind: u8,
        group_name: String,
        kind_name: String,
        body: MetadataChangeBody,
    }

    /// One current state item. See [`MetadataChangeRecord`] for the codes.
    struct MetadataCurrentItem {
        form: MetadataChangeForm,
        group: u8,
        group_name: String,
        body: MetadataChangeBody,
    }

    /// One page of the change log or of the current state. `status` and
    /// `phase` are wire codes.
    struct MetadataChanges {
        status: u8,
        phase: u8,
        has_log_id: bool,
        log_id_lo: u64,
        log_id_hi: u64,
        oldest_op: u64,
        retained_since: u64,
        head_op: u64,
        has_next: bool,
        next: MetadataChangeCursor,
        has_more: bool,
        records: Vec<MetadataChangeRecord>,
        items: Vec<MetadataCurrentItem>,
        has_current_page_token: bool,
        current_page_token: MetadataCurrentPageToken,
    }

    /// The order of a list page. The values are the wire codes.
    #[repr(u8)]
    enum PageOrder {
        Id = 0,
        Created = 1,
    }

    /// One list page query. The cursor travels as bytes, so the bridge refuses
    /// text that is not UTF-8 with `InvalidCommand`. The flag keeps an absent
    /// cursor apart from an empty one, which is refused.
    struct PageQuery {
        order: PageOrder,
        descending: bool,
        limit: u32,
        has_cursor: bool,
        cursor: Vec<u8>,
    }

    /// One page query of a list of named entities: streams, topics, consumer
    /// groups and users. The name travels as bytes with a flag, as the cursor
    /// does.
    struct NamedPageQuery {
        page: PageQuery,
        has_name: bool,
        name: Vec<u8>,
    }

    /// One page of a list, with one struct for each list. `next` is the
    /// `pg1_` text of the cursor of the next page when `has_next` is set.
    struct StreamsPage {
        items: Vec<Stream>,
        has_next: bool,
        next: String,
    }

    struct TopicsPage {
        items: Vec<Topic>,
        has_next: bool,
        next: String,
    }

    struct PartitionsPage {
        items: Vec<Partition>,
        has_next: bool,
        next: String,
    }

    struct ConsumerGroupsPage {
        items: Vec<ConsumerGroup>,
        has_next: bool,
        next: String,
    }

    struct UsersPage {
        items: Vec<UserInfo>,
        has_next: bool,
        next: String,
    }

    extern "Rust" {
        /// The position after one delivered message, from `checkpoint` or
        /// `checkpoint_at` of a batch. A commit stores its offset, which
        /// covers every earlier message of its partition. It keeps the
        /// context of its batch, so a delayed commit fails after a change of
        /// the partition history, and a reader commits only the checkpoints
        /// that it delivered.
        type Checkpoint;
        type Client;
        type IggyConsumer;
        /// The position after a batch, from `continuation` of the batch or
        /// `skip` of a read error. It keeps the partition and the context of
        /// its batch: a read of another partition refuses it, and a read after
        /// a change of the partition history fails with HistoryUnavailable
        /// (87).
        type Continuation;
        type GeoConsumer;
        /// Where a message of a geo consumer was written: the topic in this
        /// cluster, or the shadow topic of another datacenter.
        type GeoOrigin;
        /// Zero-copy owner of a geo message returned by `GeoConsumer::next`.
        type GeoReceivedMessageHandle;
        type JoinGrantSecret;
        type PartitionReader;
        /// A poll that runs in the background, from `start_poll_messages`.
        /// Destroying it cancels the poll.
        type PendingPoll;
        /// Zero-copy owner of a polled batch returned by polls and readers.
        type PolledBatch;
        type Producer;
        /// Zero-copy owner of one message returned by `IggyConsumer::next`.
        type ReceivedMessageHandle;
        /// Single-allocation payload buffer filled directly from C++ in one pass.
        type SendPayloadBuffer;

        // Client functions
        fn new_connection(config: IggyClientConfig) -> Result<*mut Client>;
        fn from_connection_string(connection_string: String) -> Result<*mut Client>;
        fn login_user(
            self: &Client,
            username: String,
            password: String,
            error_info: &mut ErrorInfo,
        ) -> Result<LoginInfo>;
        fn logout_user(self: &Client, error_info: &mut ErrorInfo) -> Result<()>;
        fn connect(self: &Client, error_info: &mut ErrorInfo) -> Result<()>;
        fn resolve_operation(
            self: &Client,
            op: u64,
            timeout_micros: u64,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn abandon_operation(self: &Client, op: u64, error_info: &mut ErrorInfo) -> Result<()>;
        fn create_stream(
            self: &Client,
            stream_name: String,
            options: StreamCreateOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<StreamDetails>;
        fn update_stream(
            self: &Client,
            stream_id: Identifier,
            options: StreamUpdateOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn get_streams(self: &Client, error_info: &mut ErrorInfo) -> Result<Vec<Stream>>;
        /// Reads one page of the streams the caller may read. An invalid query fails
        /// with InvalidCommand (3) before anything is sent, as on the other page calls.
        fn get_streams_page(
            self: &Client,
            query: NamedPageQuery,
            error_info: &mut ErrorInfo,
        ) -> Result<StreamsPage>;
        /// Empty when the stream does not exist: cxx has no `Option`.
        fn get_stream(
            self: &Client,
            stream_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<StreamDetails>>;
        fn delete_stream(
            self: &Client,
            stream_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn create_topic(
            self: &Client,
            stream_id: Identifier,
            topic_name: String,
            options: TopicCreateOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<TopicDetails>;
        /// Empty when the stream or the topic does not exist.
        fn get_topic(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<TopicDetails>>;
        fn get_topics(
            self: &Client,
            stream_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<Topic>>;
        fn get_topics_page(
            self: &Client,
            stream_id: Identifier,
            query: NamedPageQuery,
            error_info: &mut ErrorInfo,
        ) -> Result<TopicsPage>;
        fn update_topic(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            options: TopicUpdateOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn delete_topic(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn create_partitions(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partitions_count: u32,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn delete_partitions(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partitions_count: u32,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn get_partitions_page(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            query: PageQuery,
            error_info: &mut ErrorInfo,
        ) -> Result<PartitionsPage>;
        fn create_consumer_group(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            name: String,
            error_info: &mut ErrorInfo,
        ) -> Result<ConsumerGroupDetails>;
        /// Empty when the consumer group does not exist, and over HTTP also
        /// when the stream or the topic does not exist.
        fn get_consumer_group(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            group_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<ConsumerGroupDetails>>;
        fn get_consumer_groups(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<ConsumerGroup>>;
        fn get_consumer_groups_page(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            query: NamedPageQuery,
            error_info: &mut ErrorInfo,
        ) -> Result<ConsumerGroupsPage>;
        fn delete_consumer_group(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            group_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn join_consumer_group(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            group_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn leave_consumer_group(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            group_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn store_consumer_offset(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partition_id: u32,
            consumer: Consumer,
            offset: u64,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Empty when the consumer has no stored offset in the partition.
        fn get_consumer_offset(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partition_id: u32,
            consumer: Consumer,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<ConsumerOffsetInfo>>;
        fn delete_consumer_offset(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partition_id: u32,
            consumer: Consumer,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Stores the offset of `checkpoint` under its context. Every retry
        /// keeps the context, so a deleted or recreated partition fails with
        /// HistoryUnavailable (87) and a lost consumer-group owner with
        /// ConsumerGroupPartitionNotOwned (5009).
        fn store_consumer_position(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            consumer: Consumer,
            checkpoint: &Checkpoint,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Deletes the stored offset of the partition of `checkpoint` under
        /// its context, so a deleted or recreated partition fails with
        /// HistoryUnavailable (87), a lost consumer-group owner with
        /// ConsumerGroupPartitionNotOwned (5009), and a missing offset with
        /// ConsumerOffsetNotFound (3021). The offset of `checkpoint` is not
        /// used.
        fn delete_consumer_position(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            consumer: Consumer,
            checkpoint: &Checkpoint,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;

        fn default_poll_options() -> PollOptions;
        /// Reads one partition once. A strategy takes the context that the
        /// cached route reports. After another client deleted and recreated
        /// the partition, one call can fail with HistoryUnavailable (87), or
        /// ConsumerGroupPartitionNotOwned (5009) for a consumer group. The
        /// failed route is dropped and the next call routes again.
        ///
        /// With `CommitPolicy::OnRead`, a lost reply returns
        /// `FetchProgressUncertain` (14010). Progress calls on that partition
        /// return `PartitionLaneBlocked` (14009) until a definitive late binary
        /// reply or `abandon_operation` releases the block. If the reply
        /// arrived first, `abandon_operation` returns `OperationNotRetained`
        /// (14008).
        fn poll_messages(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partition_id: u32,
            consumer: Consumer,
            strategy: PollingStrategy,
            options: PollOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<Box<PolledBatch>>;
        /// Reads on from the continuation of a batch of the same partition.
        /// A continuation of another partition fails with InvalidCommand (3).
        #[cxx_name = "poll_messages"]
        fn poll_messages_from(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partition_id: u32,
            consumer: Consumer,
            continuation: &Continuation,
            options: PollOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<Box<PolledBatch>>;
        fn is_present(self: &PolledBatch) -> bool;
        fn partition_id(self: &PolledBatch) -> u32;
        fn current_offset(self: &PolledBatch) -> u64;
        fn count(self: &PolledBatch) -> u32;
        fn len(self: &PolledBatch) -> usize;
        fn message_header(self: &PolledBatch, index: usize) -> PolledMessageHeader;
        fn message_payload(self: &PolledBatch, index: usize) -> &[u8];
        fn message_user_headers(self: &PolledBatch, index: usize) -> Vec<HeaderEntry>;
        /// The position after the last message, to commit the whole batch.
        /// Fails for an empty batch.
        fn checkpoint(self: &PolledBatch) -> Result<Box<Checkpoint>>;
        /// The position after `messages[index]`, to commit a processed part
        /// of the batch. Fails for an index out of range.
        fn checkpoint_at(self: &PolledBatch, index: usize) -> Result<Box<Checkpoint>>;
        /// The position after the batch, for the next read of its partition.
        /// An empty batch keeps the start of its request.
        fn continuation(self: &PolledBatch) -> Box<Continuation>;
        fn is_present(self: &ReceivedMessageHandle) -> bool;
        fn partition_id(self: &ReceivedMessageHandle) -> u32;
        fn current_offset(self: &ReceivedMessageHandle) -> u64;
        fn header(self: &ReceivedMessageHandle) -> PolledMessageHeader;
        fn payload(self: &ReceivedMessageHandle) -> &[u8];
        fn user_headers(self: &ReceivedMessageHandle) -> Vec<HeaderEntry>;
        fn checkpoint(self: &ReceivedMessageHandle) -> Result<Box<Checkpoint>>;
        fn is_present(self: &GeoReceivedMessageHandle) -> bool;
        fn partition_id(self: &GeoReceivedMessageHandle) -> u32;
        fn current_offset(self: &GeoReceivedMessageHandle) -> u64;
        fn header(self: &GeoReceivedMessageHandle) -> PolledMessageHeader;
        fn payload(self: &GeoReceivedMessageHandle) -> &[u8];
        fn user_headers(self: &GeoReceivedMessageHandle) -> Vec<HeaderEntry>;
        fn checkpoint(self: &GeoReceivedMessageHandle) -> Result<Box<Checkpoint>>;
        fn origin(self: &GeoReceivedMessageHandle) -> Result<Box<GeoOrigin>>;
        fn partition_id(self: &Checkpoint) -> u32;
        /// The offset of the delivered message, which a commit stores.
        fn offset(self: &Checkpoint) -> u64;
        fn copy(self: &Checkpoint) -> Box<Checkpoint>;
        /// offset after a batch with messages. After an empty batch, the kind
        /// of its start: offset, timestamp, last or next, where first becomes
        /// offset 0.
        fn kind(self: &Continuation) -> String;
        /// The offset or the timestamp of the next read, zero for last and
        /// next.
        fn value(self: &Continuation) -> u64;
        fn copy(self: &Continuation) -> Box<Continuation>;

        /// Starts a poll in the background, as `poll_messages` does, so the
        /// caller can wait for it in steps or cancel it.
        fn start_poll_messages(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partition_id: u32,
            consumer: Consumer,
            strategy: PollingStrategy,
            options: PollOptions,
        ) -> Result<Box<PendingPoll>>;
        /// Waits up to `timeout_micros` for the batch of the poll. Returns a
        /// batch with `is_present() == false` while still running. Once a
        /// completed batch or error has been delivered, or after a confirmed
        /// cancellation ends without a reply, subsequent waits fail. A result
        /// that completed before `cancel` (or arrived during a committing
        /// cancel) is still delivered to one `wait`.
        fn wait(
            self: &PendingPoll,
            timeout_micros: u64,
            error_info: &mut ErrorInfo,
        ) -> Result<Box<PolledBatch>>;
        /// Requests cancellation of the poll, also while another thread waits
        /// for it. Non-committing polls abort immediately. Committing polls
        /// cancel before dispatch when unsent, send a server cancel frame on
        /// binary transports when parked, and wait up to 2 s for a definitive
        /// reply; if the reply does not arrive within 2 s, the task stays
        /// active until `wait` settles it or the handle drops. Already
        /// completed batches and independent errors are kept for one `wait`.
        fn cancel(self: &PendingPoll);

        /// Builds a reader of the partitions of a topic, with routing and
        /// prefetch. A consumer group reads the assignment of its member: the
        /// reader joins the group here, joins again after a session loss, and
        /// leaves it in `close`.
        fn reader(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            consumer: Consumer,
            options: ReaderOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<Box<PartitionReader>>;
        /// Waits up to `timeout_micros` for the next batch of one partition.
        /// A handle with `is_present() == false` means that the time ran out.
        fn next(
            self: &PartitionReader,
            timeout_micros: u64,
            error_info: &mut ReadErrorInfo,
        ) -> Result<Box<PolledBatch>>;
        /// Stores the offset of a checkpoint that this reader delivered. A
        /// checkpoint of an older generation of its partition, or at or below
        /// the last commit, stores nothing. Refused with
        /// `CommitPolicy::OnRead`. C++ cannot cancel the call, so it ends at a
        /// deadline 10 s after its start: after a refusal for an earlier owner
        /// (5009), the read of the new owner retries only until then, and the
        /// call fails with the refusal.
        fn commit(
            self: &PartitionReader,
            checkpoint: &Checkpoint,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Counts a checkpoint that this reader delivered under
        /// `CommitPolicy::Auto` and stores nothing now: the policy stores the
        /// latest counted position. With `CommitAfter::Marked` only marks
        /// count. Refused with InvalidCommand (3) without `Auto` and for a
        /// checkpoint that this reader did not deliver.
        fn mark(
            self: &PartitionReader,
            checkpoint: &Checkpoint,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Sets the next read position of a partition and drops its queued
        /// batches. It resumes a stopped partition. With `CommitPolicy::OnRead`
        /// a seek to an offset above 0 first stores the offset before it, so a
        /// restart resumes at the new position. A seek to offset 0 or `first`
        /// deletes the stored offset, and a seek to a timestamp stores the
        /// offset before the first message at the timestamp, if there is one.
        /// A failed read, lookup, store or delete fails the seek with nothing
        /// moved. Every other seek stores nothing. It ends at a deadline 10 s
        /// after its start, as `commit` does.
        fn seek(
            self: &PartitionReader,
            partition_id: u32,
            start: PollingStrategy,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Moves a partition to the continuation of one of its batches, or
        /// past a message that does not decode with the `skip` of its read
        /// error. A continuation of another partition fails with
        /// InvalidCommand (3).
        #[cxx_name = "seek"]
        fn seek_to(
            self: &PartitionReader,
            partition_id: u32,
            continuation: &Continuation,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// The partitions of a standalone consumer, or the current assignment
        /// of a group member.
        fn partitions(self: &PartitionReader) -> Result<Vec<u32>>;
        /// Stops the reader. With `CommitPolicy::Auto`, it stores the latest
        /// counted position of each partition. With `CommitPolicy::OnRead`,
        /// it moves the offset of each partition back to its last delivered
        /// message. A group reader then leaves its group. A second call does nothing,
        /// and every other call on a closed reader fails. Dropping a reader
        /// without `close` moves no offset back.
        fn close(self: &PartitionReader, error_info: &mut ErrorInfo) -> Result<()>;

        fn copy_bytes(bytes: &[u8], check_payload_size: bool) -> Result<Vec<u8>>;
        fn make_message(payload: Vec<u8>, user_headers: Vec<HeaderEntry>) -> IggyMessageToSend;

        fn send_messages(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partitioning_kind: String,
            partitioning_value: Vec<u8>,
            messages: Vec<IggyMessageToSend>,
            error_info: &mut ErrorInfo,
        ) -> Result<SendMessagesResponse>;
        fn max_payload_size() -> usize;
        fn validate_payload_size(len: usize) -> Result<()>;
        #[cfg(feature = "test-util")]
        fn send_payload_buffer_allocations() -> u64;
        fn new_send_payload_buffer(total_payload_bytes: usize) -> Box<SendPayloadBuffer>;
        fn as_mut_slice(self: &mut SendPayloadBuffer) -> &mut [u8];
        fn send_batch_flat(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partitioning_kind: &str,
            partitioning_value: &[u8],
            metas: &[FlatMessageMeta],
            payloads: Box<SendPayloadBuffer>,
            headers: &[FlatHeaderMeta],
            header_bytes: &[u8],
            error_info: &mut ErrorInfo,
        ) -> Result<SendMessagesResponse>;
        fn get_stats(self: &Client, error_info: &mut ErrorInfo) -> Result<Stats>;
        fn get_me(self: &Client, error_info: &mut ErrorInfo) -> Result<ClientInfoDetails>;
        /// Empty when no connected client has the id.
        fn get_client(
            self: &Client,
            client_id: u32,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<ClientInfoDetails>>;
        fn get_clients(self: &Client, error_info: &mut ErrorInfo) -> Result<Vec<ClientInfo>>;
        /// Serves the option catalog of one scope, named "topic", "stream" or
        /// "user". A scope with no keys yet answers with an empty vector, which
        /// is an empty catalog rather than a failure.
        fn describe_options(
            self: &Client,
            scope: String,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<OptionSpec>>;
        /// Reads one page of the metadata change log or of the current state.
        /// Needs root or the global manage_servers permission. An invalid
        /// query fails with InvalidCommand (3) before anything is sent.
        fn get_metadata_changes(
            self: &Client,
            query: MetadataChangesQuery,
            error_info: &mut ErrorInfo,
        ) -> Result<MetadataChanges>;
        /// Fingerprint of a 32-byte stream key, computed locally.
        fn encryption_key_fingerprint(key: &[u8], error_info: &mut ErrorInfo) -> Result<String>;
        /// Fingerprint of a stream key given as canonical padded base64.
        fn encryption_key_fingerprint_base64(
            key: &str,
            error_info: &mut ErrorInfo,
        ) -> Result<String>;
        fn parse_metadata_change_cursor(
            text: &[u8],
            error_info: &mut ErrorInfo,
        ) -> Result<MetadataChangeCursor>;
        fn parse_metadata_current_page_token(
            text: &[u8],
            error_info: &mut ErrorInfo,
        ) -> Result<MetadataCurrentPageToken>;
        fn validate_metadata_changes_query(
            query: MetadataChangesQuery,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// The binary request payload of a query, without validating it.
        fn encode_metadata_changes_query(
            query: MetadataChangesQuery,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<u8>>;
        /// Decodes a response payload as the binary transports carry it.
        fn decode_metadata_changes(
            payload: &[u8],
            error_info: &mut ErrorInfo,
        ) -> Result<MetadataChanges>;
        fn decode_metadata_change_record(
            bytes: &[u8],
            error_info: &mut ErrorInfo,
        ) -> Result<MetadataChangeRecord>;
        fn decode_metadata_current_item(
            bytes: &[u8],
            error_info: &mut ErrorInfo,
        ) -> Result<MetadataCurrentItem>;
        fn ping(self: &Client, error_info: &mut ErrorInfo) -> Result<()>;
        fn heartbeat_interval(self: &Client) -> u64;
        fn get_connection_info(self: &Client) -> ConnectionInfo;
        fn snapshot(
            self: &Client,
            snapshot_compression: String,
            snapshot_types: Vec<String>,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<u8>>;
        fn send_binary_request(
            self: &Client,
            code: u32,
            payload: Vec<u8>,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<u8>>;
        fn send_binary_request_to_replica(
            self: &Client,
            code: u32,
            payload: Vec<u8>,
            replica_id: u8,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<u8>>;

        fn disconnect(self: &Client, error_info: &mut ErrorInfo) -> Result<()>;
        fn shutdown(self: &Client, error_info: &mut ErrorInfo) -> Result<()>;
        // fn subscribe_events(self: &Client) -> Result<()>;
        fn delete_segments(
            self: &Client,
            stream_id: Identifier,
            topic_id: Identifier,
            partition_id: u32,
            segments_count: u32,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Empty when the user does not exist.
        fn get_user(
            self: &Client,
            user_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<UserInfoDetails>>;
        fn get_users(self: &Client, error_info: &mut ErrorInfo) -> Result<Vec<UserInfo>>;
        fn get_users_page(
            self: &Client,
            query: NamedPageQuery,
            error_info: &mut ErrorInfo,
        ) -> Result<UsersPage>;
        fn create_user(
            self: &Client,
            username: String,
            password: String,
            status: UserStatus,
            has_permissions: bool,
            permissions: Permissions,
            options: UserCreateOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<UserInfoDetails>;
        fn delete_user(
            self: &Client,
            user_id: Identifier,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn update_user(
            self: &Client,
            user_id: Identifier,
            options: UserUpdateOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn update_permissions(
            self: &Client,
            user_id: Identifier,
            has_permissions: bool,
            permissions: Permissions,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn change_password(
            self: &Client,
            user_id: Identifier,
            current_password: String,
            new_password: String,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn generate_cluster_request_id() -> Result<String>;
        fn generate_join_grant_secret() -> Result<Box<JoinGrantSecret>>;
        fn expose_hex(self: &JoinGrantSecret) -> String;
        fn derive_join_grant_verifier_from_secret(
            cluster_id: &str,
            secret: &JoinGrantSecret,
        ) -> Result<String>;
        fn derive_join_grant_verifier(cluster_id: &str, secret: &str) -> Result<String>;
        fn get_cluster_members_page(
            self: &Client,
            query: PageQuery,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMembers>;
        fn get_cluster_operation(
            self: &Client,
            selector: &ClusterOperationSelector,
            query: PageQuery,
            info: &mut ErrorInfo,
        ) -> Result<ClusterOperation>;
        fn admit_cluster_node(
            self: &Client,
            request: AdmitClusterNode,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMutation>;
        fn cancel_cluster_operation(
            self: &Client,
            request: &CancelClusterOperation,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMutation>;
        fn move_cluster_partition(
            self: &Client,
            request: MoveClusterPartition,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMutation>;
        fn evacuate_cluster_node(
            self: &Client,
            request: &EvacuateClusterNode,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMutation>;
        fn redistribute_cluster_nodes(
            self: &Client,
            request: RedistributeClusterNodes,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMutation>;
        fn replace_cluster_node(
            self: &Client,
            request: &ReplaceClusterNode,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMutation>;
        fn maintain_cluster_node(
            self: &Client,
            request: &MaintainClusterNode,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMutation>;
        fn promote_metadata_voters(
            self: &Client,
            request: PromoteMetadataVoters,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMutation>;
        fn remove_metadata_voter(
            self: &Client,
            request: &RemoveMetadataVoter,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMutation>;
        fn activate_release(
            self: &Client,
            request: &ActivateRelease,
            info: &mut ErrorInfo,
        ) -> Result<ClusterMutation>;
        fn get_cluster_metadata(
            self: &Client,
            error_info: &mut ErrorInfo,
        ) -> Result<ClusterMetadata>;
        /// Reads the name, the geo origin and the cluster uid of the cluster
        /// behind the connection. Any signed-in user may read them.
        fn get_cluster_identity(
            self: &Client,
            error_info: &mut ErrorInfo,
        ) -> Result<ClusterIdentity>;
        /// Retires the geo origin of a datacenter that never returns. Needs
        /// root or the global manage_servers permission.
        fn retire_geo_origin(self: &Client, origin: &str, error_info: &mut ErrorInfo)
        -> Result<()>;
        fn get_personal_access_tokens(
            self: &Client,
            error_info: &mut ErrorInfo,
        ) -> Result<Vec<PersonalAccessTokenInfo>>;
        fn create_personal_access_token(
            self: &Client,
            name: String,
            expiry_kind: String,
            expiry_value: u64,
            error_info: &mut ErrorInfo,
        ) -> Result<String>;
        fn delete_personal_access_token(
            self: &Client,
            name: &str,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Signs the connected client in with a personal access token, as
        /// `login_user` does with a password.
        fn login_with_personal_access_token(
            self: &Client,
            token: &str,
            error_info: &mut ErrorInfo,
        ) -> Result<LoginInfo>;

        unsafe fn delete_client(client: *mut Client);

        // Identifier functions
        fn set_string(self: &mut Identifier, id: String) -> Result<()>;
        fn set_numeric(self: &mut Identifier, id: u32) -> Result<()>;

        /// Builds and initializes a consumer named `name`. With `group` it is a
        /// member of the consumer group `name`, which it creates if needed
        /// unless `options` set `do_not_create_group`, joins here and leaves in
        /// `close`. Otherwise it reads the partitions of `options`.
        fn consumer(
            self: &Client,
            name: String,
            stream_id: Identifier,
            topic_id: Identifier,
            group: bool,
            options: ConsumerOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<Box<IggyConsumer>>;
        /// Waits up to `timeout_micros` for the next message. A handle with
        /// `is_present() == false` means that the time ran out. Under
        /// `CommitAfter::Processing` it counts the message handed over before.
        /// The consumer stays usable after an error and retries by itself.
        fn next(
            self: &IggyConsumer,
            timeout_micros: u64,
            info: &mut ReceivedMessageInfo,
            error_info: &mut ReadErrorInfo,
        ) -> Result<Box<ReceivedMessageHandle>>;
        /// Stores the offset of a checkpoint that this consumer handed over.
        /// Refused with `CommitPolicy::OnRead`. It ends at a deadline 10 s
        /// after its start, as the `commit` of a reader does.
        fn commit(
            self: &IggyConsumer,
            checkpoint: &Checkpoint,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Counts a checkpoint that this consumer handed over, under
        /// `CommitPolicy::Auto`.
        fn mark(
            self: &IggyConsumer,
            checkpoint: &Checkpoint,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Sets the next read position of a partition. With
        /// `CommitPolicy::OnRead` a seek to an offset above 0 first stores the
        /// offset before it, a seek to offset 0 or `first` deletes the stored
        /// offset, and a seek to a timestamp stores the offset before the first
        /// message at the timestamp, if there is one. A failed read, lookup,
        /// store or delete fails the seek with nothing moved. Every other seek
        /// stores nothing. It ends at a deadline 10 s after its start, as the
        /// `commit` of a reader does.
        fn seek(
            self: &IggyConsumer,
            partition_id: u32,
            start: PollingStrategy,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        #[cxx_name = "seek"]
        fn seek_to(
            self: &IggyConsumer,
            partition_id: u32,
            continuation: &Continuation,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Stops the consumer. With Auto, returns an error if storing the final
        /// counted offsets fails or times out. A second call does nothing.
        fn close(self: &IggyConsumer, error_info: &mut ErrorInfo) -> Result<()>;

        /// Builds and initializes a member of the consumer group `name` that
        /// reads a geo topic together with its shadow topics. `options` apply to
        /// the consumer of each topic. It fails with InvalidConfiguration (2)
        /// for a topic that is not a geo topic and for a shadow stream, and with
        /// FeatureUnavailable (5) over HTTP.
        fn geo_consumer(
            self: &Client,
            name: String,
            stream_id: Identifier,
            topic_id: Identifier,
            geo_options: GeoConsumerOptions,
            options: ConsumerOptions,
            error_info: &mut ErrorInfo,
        ) -> Result<Box<GeoConsumer>>;
        /// As `next` of a consumer. An error of one topic stops no other topic.
        fn next(
            self: &GeoConsumer,
            timeout_micros: u64,
            error_info: &mut GeoReadErrorInfo,
        ) -> Result<Box<GeoReceivedMessageHandle>>;
        /// Stores the offset of a checkpoint in the topic that handed it over.
        fn commit(
            self: &GeoConsumer,
            checkpoint: &Checkpoint,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        fn mark(
            self: &GeoConsumer,
            checkpoint: &Checkpoint,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Sets the next read position of a partition in the topic of `origin`.
        fn seek(
            self: &GeoConsumer,
            origin: &GeoOrigin,
            partition_id: u32,
            start: PollingStrategy,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        #[cxx_name = "seek"]
        fn seek_to(
            self: &GeoConsumer,
            origin: &GeoOrigin,
            partition_id: u32,
            continuation: &Continuation,
            error_info: &mut ErrorInfo,
        ) -> Result<()>;
        /// Stops the consumer of each topic, as `close` of a consumer does.
        fn close(self: &GeoConsumer, error_info: &mut ErrorInfo) -> Result<()>;
        fn is_local(self: &GeoOrigin) -> bool;
        /// The origin of the datacenter that wrote the message. Empty for the
        /// topic in this cluster.
        fn name(self: &GeoOrigin) -> &str;
        fn copy(self: &GeoOrigin) -> Box<GeoOrigin>;
        fn equals(self: &GeoOrigin, other: &GeoOrigin) -> bool;

        // Producer methods
        // fn stream(self: &Producer) -> Result<Identifier>;
        // fn topic(self: &Producer) -> Result<Identifier>;
        // fn init(self: &Producer) -> Result<()>;
        // fn send(self: &Producer, messages: Vec<IggyMessageToSend>) -> Result<()>;
        // fn send_one(self: &Producer, message: IggyMessageToSend) -> Result<()>;
        // fn send_with_partitioning(self: &Producer, partitioning_kind: String, partitioning_value: Vec<u8>, messages: Vec<IggyMessageToSend>) -> Result<()>;
        // fn send_to(self: &Producer, stream_id: Identifier, topic_id: Identifier, partitioning_kind: String, partitioning_value: Vec<u8>, messages: Vec<IggyMessageToSend>) -> Result<()>;
        // fn shutdown(self: &mut Producer) -> Result<()>;
        // unsafe fn delete_producer(producer: *mut Producer) -> Result<()>;
    }
}
