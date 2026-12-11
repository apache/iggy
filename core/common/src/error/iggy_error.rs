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

use crate::Identifier;
use crate::utils::topic_size::MaxTopicSize;
use crate::{IggyMessage, SendMessagesConfirmationResponse, utils::byte_size::IggyByteSize};
use iggy_binary_protocol::requests::partitions::retire_consumer_group_owners::CONSUMER_GROUP_OWNERS_MAX;
use std::sync::Arc;
use strum::{EnumDiscriminants, FromRepr, IntoStaticStr};
use thiserror::Error;

// A gap in the discriminants is a RETIRED code, not free space. Shipped SDKs
// keep their own code tables (foreign/go/errors/errors.yaml,
// foreign/node/src/wire/error.code.ts) that still map the old meaning, and
// Go's is a typed error matched by errors.Is, so refilling a gap reroutes
// caller control flow. Allocate above the highest code in its range.
#[derive(Clone, Debug, Error, EnumDiscriminants, IntoStaticStr, FromRepr, Default)]
#[repr(u32)]
#[strum(serialize_all = "snake_case")]
#[strum_discriminants(
    vis(pub),
    derive(FromRepr, IntoStaticStr),
    strum(serialize_all = "snake_case")
)]
#[non_exhaustive]
pub enum IggyError {
    #[default]
    #[error("Error")]
    Error = 1,
    #[error("Invalid configuration")]
    InvalidConfiguration = 2,
    #[error("Invalid command")]
    InvalidCommand = 3,
    #[error("Invalid format")]
    InvalidFormat = 4,
    #[error("Feature is unavailable")]
    FeatureUnavailable = 5,
    #[error("Invalid identifier")]
    InvalidIdentifier = 6,
    #[error("Invalid version: {0}")]
    InvalidVersion(String) = 7,
    #[error("Disconnected")]
    Disconnected = 8,
    #[error("Cannot establish connection")]
    CannotEstablishConnection = 9,
    #[error("Cannot create base directory, Path: {0}")]
    CannotCreateBaseDirectory(String) = 10,
    #[error("Cannot create runtime directory, Path: {0}")]
    CannotCreateRuntimeDirectory(String) = 11,
    #[error("Cannot remove runtime directory, Path: {0}")]
    CannotRemoveRuntimeDirectory(String) = 12,
    #[error("Cannot create state directory, Path: {0}")]
    CannotCreateStateDirectory(String) = 13,
    #[error("State file not found")]
    StateFileNotFound = 14,
    #[error("State file corrupted")]
    StateFileCorrupted = 15,
    #[error("Invalid state entry checksum: {0}, expected: {1}, for index: {2}")]
    InvalidStateEntryChecksum(u64, u64, u64) = 16,
    #[error("Cannot open database, Path: {0}")]
    CannotOpenDatabase(String) = 19,
    #[error("Resource with key: {0} was not found.")]
    ResourceNotFound(String) = 20,
    #[error("Cannot close WebSocket connection")]
    CannotCloseWebSocketConnection(String) = 21,
    #[error("Stale client")]
    StaleClient = 30,
    #[error("TCP error")]
    TcpError = 31,
    #[error("QUIC error")]
    QuicError = 32,
    #[error("Invalid server address")]
    InvalidServerAddress = 33,
    #[error("Invalid client address")]
    InvalidClientAddress = 34,
    #[error("Invalid IP address: {0}:{1}")]
    InvalidIpAddress(String, String) = 35,
    #[error("Http error {0}")]
    HttpError(String) = 36,
    #[error("Invalid API URL: {0}")]
    InvalidApiUrl(String) = 37,
    #[error("Unauthenticated")]
    Unauthenticated = 40,
    #[error("Unauthorized")]
    Unauthorized = 41,
    #[error("Invalid credentials")]
    InvalidCredentials = 42,
    #[error("Invalid username")]
    InvalidUsername = 43,
    #[error("Invalid password")]
    InvalidPassword = 44,
    #[error("Invalid user status")]
    InvalidUserStatus = 45,
    #[error("User already exists")]
    UserAlreadyExists = 46,
    #[error("User inactive")]
    UserInactive = 47,
    #[error("Cannot delete user with ID: {0}")]
    CannotDeleteUser(u32) = 48,
    #[error("Cannot change permissions for user with ID: {0}")]
    CannotChangePermissions(u32) = 49,
    #[error("Invalid personal access token name")]
    InvalidPersonalAccessTokenName = 50,
    #[error("Personal access token: {0} for user with ID: {1} already exists")]
    PersonalAccessTokenAlreadyExists(String, u32) = 51,
    #[error("User with ID: {0} has reached the maximum number of personal access tokens: {1}")]
    PersonalAccessTokensLimitReached(u32, u32) = 52,
    #[error("Invalid personal access token")]
    InvalidPersonalAccessToken = 53,
    #[error("Personal access token: {0} for user with ID: {1} has expired.")]
    PersonalAccessTokenExpired(String, u32) = 54,
    #[error("Users limit reached.")]
    UsersLimitReached = 55,
    #[error("Invalid personal access token expiry")]
    InvalidPersonalAccessTokenExpiry = 56,
    #[error("Request outcome unknown; it may have applied")]
    TransientNotCommitted = 57,
    #[error("Request transiently not accepted; retry, on any replica")]
    TransientNotAccepted = 58,
    #[error("Request already applied; its reply is no longer available")]
    RequestAlreadyApplied = 59,
    #[error("Not connected")]
    NotConnected = 61,
    #[error("Client shutdown")]
    ClientShutdown = 63,
    #[error("Invalid TLS domain")]
    InvalidTlsDomain = 64,
    #[error("Invalid TLS certificate path")]
    InvalidTlsCertificatePath = 65,
    #[error("Invalid TLS certificate")]
    InvalidTlsCertificate = 66,
    #[error("Failed to add certificate")]
    FailedToAddCertificate = 67,
    #[error("Invalid encryption key")]
    InvalidEncryptionKey = 70,
    #[error("Cannot encrypt data")]
    CannotEncryptData = 71,
    #[error("Cannot decrypt data")]
    CannotDecryptData = 72,
    #[error("Invalid JWT algorithm: {0}")]
    InvalidJwtAlgorithm(String) = 73,
    #[error("Invalid JWT secret")]
    InvalidJwtSecret = 74,
    #[error("JWT is missing")]
    JwtMissing = 75,
    #[error("Cannot generate JWT")]
    CannotGenerateJwt = 76,
    #[error("Access token is missing")]
    AccessTokenMissing = 77,
    #[error("Invalid access token")]
    InvalidAccessToken = 78,
    #[error("Cannot fetch JWKS from URL: {0}")]
    CannotFetchJwks(String) = 79,
    #[error("Invalid size bytes")]
    InvalidSizeBytes = 80,
    #[error("Invalid UTF-8")]
    InvalidUtf8 = 81,
    #[error("Invalid number encoding")]
    InvalidNumberEncoding = 82,
    #[error("Invalid boolean value")]
    InvalidBooleanValue = 83,
    #[error("Invalid number value")]
    InvalidNumberValue = 84,
    #[error(
        "Request is below the deduplication window; outcome unknown, resending may duplicate the write"
    )]
    RequestTooOld = 85,
    /// The request names a partition incarnation that is not the current one:
    /// the partition was deleted, or recreated under the same id. Partition
    /// admission and the poll gate answer this only once the node that
    /// dispatched the request applied its `minimum_metadata_op`, and
    /// [`Self::TransientNotAccepted`] before that. Clients must not replay
    /// the request: they drop the captured context and any position read
    /// under it, route again for the current context, and send new work. A
    /// `DeleteSegments` that meets a recreated partition answers
    /// [`Self::PartitionHistoryChanged`] instead.
    #[error("The partition history is no longer available; this request cannot execute again")]
    HistoryUnavailable = 87,
    #[error("A committed lifecycle operation prevents this mutation. Retry as a new request.")]
    LifecycleBusy = 88,
    #[error("Request not accepted by a backup replica; retry on the primary of its group")]
    NotPrimary = 89,
    /// No poll progress was applied. Back off without invalidating the partition route.
    #[error("Deferred poll capacity exceeded; retry after backoff on the same replica")]
    DeferredPollCapacityExceeded = 90,
    /// This client handed out every producer id of its session. Another
    /// client, or this one after it signs in again, gets new ids.
    #[error("This client has no producer ids left in its session")]
    ProducerIdsExhausted = 91,
    /// The batch does not follow the last batch that the partition holds for
    /// its producer. Nothing was written.
    #[error("The producer batch does not follow the last batch of its producer")]
    ProducerSequenceOutOfOrder = 92,
    /// A newer epoch of the producer wrote to the partition. Nothing was
    /// written.
    #[error("A newer epoch of the producer fenced this batch")]
    ProducerEpochFenced = 93,
    /// The partition holds no state for the producer, and the batch does not
    /// start at sequence 0. Nothing was written. The producer starts a new
    /// epoch at sequence 0.
    #[error(
        "The partition does not know this producer, and the batch does not start at sequence 0"
    )]
    ProducerUnknown = 94,
    /// A batch of an idempotent producer names no partition. Its sequence
    /// counts per partition, so `Balanced` and a messages key cannot pick one.
    #[error("A producer batch must name its partition")]
    ProducerPartitionRequired = 95,
    /// The object store refused a read of tiered data for a reason that a
    /// retry does not change: rejected credentials, an archived or missing
    /// object, a malformed response, or a bucket that another cluster owns.
    /// Clients must not send the request again.
    #[error("Tiered data cannot be read from the object store; a retry does not help")]
    TieredReadFailed = 96,
    /// The reply frame of `GetClients` or of a metadata read is larger than
    /// the reply cap of a client, so the server sent this error in its place.
    /// The metadata reads are those of streams, topics, partitions, consumer
    /// groups, users, options, stats and cluster metadata. The connection
    /// stays open. A paged read returns the same data in smaller replies.
    #[error("The reply is larger than the reply size limit")]
    ReplyTooLarge = 97,
    /// Sign in with epoch-aware routing to access a partition whose voters changed.
    #[error("The partition moved to another voter set, so this client must route by epoch")]
    EpochRoutesRequired = 98,
    /// The reply needs fields that the binary protocol of this connection
    /// cannot carry, such as a cluster operation other than an admission read
    /// with protocol 0.12.3. A client on a newer protocol reads it.
    #[error("The reply needs a newer binary protocol than this connection negotiated")]
    ReplyNeedsNewerProtocol = 99,
    #[error("Client with ID: {0} was not found.")]
    ClientNotFound(u32) = 100,
    #[error("Invalid client ID")]
    InvalidClientId = 101,
    #[error("Connection closed")]
    ConnectionClosed = 206,
    #[error("Cannot parse header kind from {0}")]
    CannotParseHeaderKind(String) = 209,
    #[error("HTTP response error, status: {0}, body: {1}")]
    HttpResponseError(u16, String) = 300,
    #[error("Invalid HTTP request")]
    InvalidHttpRequest = 301,
    #[error("Invalid JSON response")]
    InvalidJsonResponse = 302,
    #[error("Invalid bytes response")]
    InvalidBytesResponse = 303,
    #[error("Empty response")]
    EmptyResponse = 304,
    #[error("Cannot create endpoint")]
    CannotCreateEndpoint = 305,
    #[error("Cannot parse URL")]
    CannotParseUrl = 306,
    #[error("WebSocket error")]
    WebSocketError = 400,
    #[error("WebSocket connection error")]
    WebSocketConnectionError = 401,
    #[error("WebSocket close error")]
    WebSocketCloseError = 402,
    #[error("WebSocket receive error")]
    WebSocketReceiveError = 403,
    #[error("WebSocket send error")]
    WebSocketSendError = 404,
    #[error("Cannot create streams directory, Path: {0}")]
    CannotCreateStreamsDirectory(String) = 1000,
    #[error("Cannot create stream with ID: {0} directory, Path: {1}")]
    CannotCreateStreamDirectory(u32, String) = 1001,
    #[error("Failed to create stream info file for stream with ID: {0}")]
    CannotCreateStreamInfo(u32) = 1002,
    #[error("Failed to update stream info for stream with ID: {0}")]
    CannotUpdateStreamInfo(u32) = 1003,
    #[error("Failed to open stream info file for stream with ID: {0}")]
    CannotOpenStreamInfo(u32) = 1004,
    #[error("Failed to read stream info file for stream with ID: {0}")]
    CannotReadStreamInfo(u32) = 1005,
    #[error("Failed to create stream with ID: {0}")]
    CannotCreateStream(u32) = 1006,
    #[error("Failed to delete stream with ID: {0}")]
    CannotDeleteStream(u32) = 1007,
    #[error("Failed to delete stream directory with ID: {0}")]
    CannotDeleteStreamDirectory(u32) = 1008,
    #[error("Stream with ID: {0} was not found.")]
    StreamIdNotFound(Identifier) = 1009,
    #[error("Stream with name: {0} was not found.")]
    StreamNameNotFound(String) = 1010,
    #[error("Stream with directory {0} was not found.")]
    StreamDirectoryNotFound(String) = 1011,
    #[error("Stream with name: {0} already exists.")]
    StreamNameAlreadyExists(String) = 1012,
    #[error("Invalid stream name")]
    InvalidStreamName = 1013,
    #[error("Invalid stream ID")]
    InvalidStreamId = 1014,
    #[error("Cannot read streams")]
    CannotReadStreams = 1015,
    #[error(
        "Max topic size cannot be lower than segment size. Max topic size: {0} < segment size: {1}."
    )]
    InvalidTopicSize(MaxTopicSize, IggyByteSize) = 1019,
    #[error("Too many streams")]
    TooManyStreams = 1020,
    #[error("The stream is a shadow of another cluster's stream and takes no writes")]
    ShadowStreamReadOnly = 1021,
    #[error("Cannot create topics directory for stream with ID: {0}, Path: {1}")]
    CannotCreateTopicsDirectory(Identifier, String) = 2000,
    #[error("Failed to create directory for topic with ID: {0} for stream with ID: {1}, Path: {2}")]
    CannotCreateTopicDirectory(usize, usize, String) = 2001,
    #[error("Failed to create topic info file for topic with ID: {0} for stream with ID: {1}.")]
    CannotCreateTopicInfo(u32, u32) = 2002,
    #[error("Failed to update topic info for topic with ID: {0} for stream with ID: {1}.")]
    CannotUpdateTopicInfo(u32, u32) = 2003,
    #[error("Failed to open topic info file for topic with ID: {0} for stream with ID: {1}.")]
    CannotOpenTopicInfo(u32, u32) = 2004,
    #[error("Failed to read topic info file for topic with ID: {0} for stream with ID: {1}.")]
    CannotReadTopicInfo(u32, u32) = 2005,
    #[error("Failed to create topic with ID: {0} for stream with ID: {1}.")]
    CannotCreateTopic(u32, u32) = 2006,
    #[error("Failed to delete topic with ID: {0} for stream with ID: {1}.")]
    CannotDeleteTopic(u32, u32) = 2007,
    #[error("Failed to delete topic directory with ID: {0} for stream with ID: {1}, Path: {2}")]
    CannotDeleteTopicDirectory(u32, u32, String) = 2008,
    #[error("Cannot poll topic")]
    CannotPollTopic = 2009,
    #[error("Topic with ID: {0} for stream with ID: {1} was not found.")]
    TopicIdNotFound(Identifier, Identifier) = 2010,
    #[error("Topic with name: {0} for stream with ID: {1} was not found.")]
    TopicNameNotFound(String, String) = 2011,
    #[error("Topic with name: {0} for stream with ID: {1} already exists.")]
    TopicNameAlreadyExists(String, Identifier) = 2013,
    #[error("Invalid topic name")]
    InvalidTopicName = 2014,
    #[error("Too many partitions")]
    TooManyPartitions = 2015,
    #[error("Invalid topic ID")]
    InvalidTopicId = 2016,
    #[error("Cannot read topics for stream with ID: {0}")]
    CannotReadTopics(u32) = 2017,
    #[error("Invalid replication factor")]
    InvalidReplicationFactor = 2018,
    #[error("Invalid partitions count")]
    InvalidPartitionsCount = 2019,
    #[error("Topic directory: {0} not found")]
    TopicDirectoryNotFound(String) = 2020,
    #[error("Too many topics")]
    TooManyTopics = 2021,
    #[error("Partitions limit reached, raise [metadata] partitions_max")]
    PartitionsLimitReached = 2022,
    #[error("Partition resizing is disabled for this fixed topic")]
    PartitionResizeDisabled = 2023,
    #[error("Cannot create partition with ID: {0} for stream with ID: {1} and topic with ID: {2}")]
    CannotCreatePartition(usize, usize, usize) = 3000,
    #[error(
        "Failed to create directory for partitions for stream with ID: {0} and topic with ID: {1}"
    )]
    CannotCreatePartitionsDirectory(usize, usize) = 3001,
    #[error(
        "Failed to create directory for partition with ID: {0} for stream with ID: {1} and topic with ID: {2}"
    )]
    CannotCreatePartitionDirectory(usize, usize, usize) = 3002,
    #[error("Cannot open partition log file")]
    CannotOpenPartitionLogFile = 3003,
    #[error("Cannot read partitions directories.")]
    CannotReadPartitions = 3004,
    #[error(
        "Failed to delete partition with ID: {0} for stream with ID: {1} and topic with ID: {2}"
    )]
    CannotDeletePartition(usize, Identifier, Identifier) = 3005,
    #[error(
        "Failed to delete partition directory with ID: {0} for stream with ID: {1} and topic with ID: {2}"
    )]
    CannotDeletePartitionDirectory(usize, usize, usize) = 3006,
    #[error("Partition with ID: {0} for topic with ID: {1} for stream with ID: {2} was not found.")]
    PartitionNotFound(usize, Identifier, Identifier) = 3007,
    #[error("Topic with ID: {0} for stream with ID: {1} has no partitions.")]
    NoPartitions(Identifier, Identifier) = 3008,
    #[error("Cannot read partitions for topic with ID: {0} for stream with ID: {1}")]
    TopicFull(Identifier, Identifier) = 3009,
    #[error("Failed to delete consumer offsets directory for path: {0}")]
    CannotDeleteConsumerOffsetsDirectory(String) = 3010,
    #[error("Failed to delete consumer offset file for path: {0}")]
    CannotDeleteConsumerOffsetFile(String) = 3011,
    #[error("Failed to create consumer offsets directory for path: {0}")]
    CannotCreateConsumerOffsetsDirectory(String) = 3012,
    /// Distinct from [`Self::TooManyPartitions`] by remedy: that one is cleared
    /// by a smaller batch, this one by deleting partitions. Ids are minted one
    /// past the highest LIVE id, and deletion truncates from the tail, so the
    /// range frees again.
    #[error("Partition id space exhausted for this topic")]
    PartitionIdSpaceExhausted = 3013,
    /// Committed metadata refused a `DeleteSegments` truncate: the partition
    /// was recreated between the offset resolve on its owning shard and the
    /// commit, so its creation revision no longer matches the resolved one.
    /// Clients must resolve the current partition state and submit a new request,
    /// rather than replay the rejected request against its previous history.
    #[error("Partition history changed after the request was resolved")]
    PartitionHistoryChanged = 3014,
    #[error("Failed to read consumers offsets from path: {0}")]
    CannotReadConsumerOffsets(String) = 3020,
    #[error("Consumer offset for consumer with ID: {0} was not found.")]
    ConsumerOffsetNotFound(usize) = 3021,
    #[error("Failed to resolve consumer with ID: {0}")]
    NotResolvedConsumer(Identifier) = 3022,
    #[error("Cannot open consumer offsets file for path: {0}")]
    CannotOpenConsumerOffsetsFile(String) = 3023,
    #[error("Consumer offset limit reached for partition, raise [partition] consumer_offsets_max")]
    TooManyConsumerOffsets = 3024,
    #[error("Segment not found")]
    SegmentNotFound = 4000,
    #[error("Segment with start offset: {0} and partition with ID: {1} is closed")]
    SegmentClosed(u64, usize) = 4001,
    #[error("Segment size is invalid")]
    InvalidSegmentSize(u64) = 4002,
    #[error("Failed to create segment log file for Path: {0}.")]
    CannotCreateSegmentLogFile(String) = 4003,
    #[error("Failed to create segment index file for Path: {0}.")]
    CannotCreateSegmentIndexFile(String) = 4004,
    #[error("Failed to create segment time index file for Path: {0}.")]
    CannotCreateSegmentTimeIndexFile(String) = 4005,
    #[error("Cannot save messages to segment.")]
    CannotSaveMessagesToSegment = 4006,
    #[error("Cannot save index to segment.")]
    CannotSaveIndexToSegment = 4007,
    #[error("Cannot save time index to segment.")]
    CannotSaveTimeIndexToSegment = 4008,
    #[error("Invalid messages count")]
    InvalidMessagesCount = 4009,
    #[error("Cannot append message")]
    CannotAppendMessage = 4010,
    #[error("Cannot read message")]
    CannotReadMessage = 4011,
    #[error("Cannot read message ID")]
    CannotReadMessageId = 4012,
    #[error("Cannot read message state")]
    CannotReadMessageState = 4013,
    #[error("Cannot read message timestamp")]
    CannotReadMessageTimestamp = 4014,
    #[error("Cannot read headers length")]
    CannotReadHeadersLength = 4015,
    #[error("Cannot read headers payload")]
    CannotReadHeadersPayload = 4016,
    #[error("Too big headers payload")]
    TooBigUserHeaders = 4017,
    #[error("Invalid header key")]
    InvalidHeaderKey = 4018,
    #[error("Invalid header value")]
    InvalidHeaderValue = 4019,
    #[error("Cannot read message length")]
    CannotReadMessageLength = 4020,
    /// The poll decoders raise it for a message record that does not decode:
    /// a batch or message header is malformed, or the parts of a record run
    /// past the bytes that hold it.
    #[error("Cannot read message payload")]
    CannotReadMessagePayload = 4021,
    #[error("Too big message payload")]
    TooBigMessagePayload = 4022,
    #[error("Too many messages")]
    TooManyMessages = 4023,
    /// Obsolete: nothing raises it, because an empty payload is valid.
    #[error("Empty message payload")]
    EmptyMessagePayload = 4024,
    /// Obsolete: nothing raises it. An empty payload is valid, and the poll
    /// decoders raise [`Self::CannotReadMessagePayload`] for a record that
    /// does not decode.
    #[error("Invalid message payload length")]
    InvalidMessagePayloadLength = 4025,
    #[error("Cannot read message checksum")]
    CannotReadMessageChecksum = 4026,
    #[error("Invalid message checksum: {0}, expected: {1}, for offset: {2}")]
    InvalidMessageChecksum(u64, u64, u64) = 4027,
    #[error("Invalid key value length")]
    InvalidKeyValueLength = 4028,
    #[error("Command length error: {0}")]
    CommandLengthError(String) = 4029,
    #[error("Incorrect Segments Count size: {0}")]
    InvalidSegmentsCount(u32) = 4030,
    #[error("Non-zero offset: {0} at index: {1}")]
    NonZeroOffset(u64, u32) = 4031,
    #[error("Non-zero timestamp: {0} at index: {1}")]
    NonZeroTimestamp(u64, u32) = 4032,
    #[error("Missing index: {0}")]
    MissingIndex(u32) = 4033,
    #[error("Invalid indexes byte size: {0}B, should be divisible by 16")]
    InvalidIndexesByteSize(u32) = 4034,
    #[error("Invalid indexes count: {0}, expected: {1}")]
    InvalidIndexesCount(u32, u32) = 4035,
    #[error("Invalid messages byte size: {0}B, expected: {1}B")]
    InvalidMessagesSize(u32, u32) = 4036,
    #[error("Too small message: {0}B, expected: {1}B")]
    TooSmallMessage(u32, u32) = 4037,
    #[error("Invalid message timestamp delta: {0} microseconds exceeds the per-batch limit")]
    InvalidMessageTimestampDelta(u64) = 4038,
    #[error("Invalid batch checksum: {0}, expected: {1}, for base offset: {2}")]
    InvalidBatchChecksum(u64, u64, u64) = 4039,
    #[error("Invalid header kind code: {0}")]
    InvalidHeaderKind(u8) = 4040,
    /// The key is only populated where the error text itself travels, which
    /// today means HTTP. A binary transport sends the code alone, so a client
    /// rebuilding this variant from it renders an empty key; `DescribeOptions`
    /// is what tells that client which keys exist.
    #[error("Unsupported option key: {0}")]
    UnsupportedOptionKey(String) = 4041,
    #[error("Invalid option value for key: {0}")]
    InvalidOptionValue(String) = 4042,
    #[error("Options block exceeds its limits: {0}")]
    OptionsBlockTooLarge(String) = 4043,
    #[error("Cannot sed messages due to client disconnection")]
    CannotSendMessagesDueToClientDisconnection = 4050,
    #[error("Background send error")]
    BackgroundSendError = 4051,
    #[error("Background send timeout")]
    BackgroundSendTimeout = 4052,
    #[error("Background send buffer is full")]
    BackgroundSendBufferFull = 4053,
    #[error("Background worker disconnected")]
    BackgroundWorkerDisconnected = 4054,
    #[error("Background send buffer overflow")]
    BackgroundSendBufferOverflow = 4055,
    #[error("Producer send failed")]
    ProducerSendFailed {
        cause: Box<IggyError>,
        failed: Arc<Vec<IggyMessage>>,
        /// How many messages at the head of `failed` the request of an
        /// `OperationUncertain` or `TransientNotCommitted` cause carried, which
        /// may have committed. Zero for any other cause.
        uncertain: usize,
        /// Confirmations of the chunks that committed before `cause`; the
        /// durable prefix of a send that was split into several requests.
        committed: Arc<Vec<SendMessagesConfirmationResponse>>,
        stream_name: Box<str>,
        topic_name: Box<str>,
    } = 4056,
    #[error("Producer closed")]
    ProducerClosed = 4057,
    #[error("Invalid offset: {0}")]
    InvalidOffset(u64) = 4100,
    #[error("Invalid reserved field value: {0}, expected: 0")]
    InvalidReservedField(u64) = 4101,
    /// The on-disk segment file length disagrees with the recovered bounds the
    /// writer was seeded with; appending would corrupt the segment, so the
    /// open fails instead. Field order: `(on_disk, expected)`.
    #[error("Segment file size on disk: {0} does not match expected size: {1}")]
    SegmentSizeMismatchAtOpen(u64, u64) = 4102,
    /// A create-only option key in an update's set or reset list.
    #[error("Option cannot be updated after creation: {0}")]
    OptionNotUpdatable(String) = 4103,
    /// A reset of a key without a default, or of a fixed resource column.
    #[error("Option cannot be reset: {0}")]
    OptionNotResettable(String) = 4104,
    /// A client sent a server-maintained or read-only option key.
    #[error("Option is read-only: {0}")]
    ReadOnlyOption(String) = 4105,
    /// A stream brought its own encryption key but the server has no
    /// encryption key configured to wrap it with.
    #[error("Stream encryption key requires a server encryption key")]
    StreamEncryptionUnavailable = 4106,
    /// A resource holds a critical option this build does not understand, so
    /// serving it could ignore a security setting.
    #[error("Unsupported critical option: {0}")]
    UnsupportedCriticalOption(String) = 4107,
    #[error("Cannot modify root user")]
    CannotModifyRootUser = 4108,
    #[error("Consumer group with ID: {0} for topic with ID: {1} was not found.")]
    ConsumerGroupIdNotFound(Identifier, Identifier) = 5000,
    #[error("Invalid consumer group ID")]
    InvalidConsumerGroupId = 5002,
    #[error("Consumer group with name: {0} for topic with ID: {1} was not found.")]
    ConsumerGroupNameNotFound(String, Identifier) = 5003,
    #[error("Consumer group with name: {0} for topic with ID: {1} already exists.")]
    ConsumerGroupNameAlreadyExists(String, Identifier) = 5004,
    #[error("Invalid consumer group name")]
    InvalidConsumerGroupName = 5005,
    #[error(
        "Consumer group member with client ID: {0} for group with ID: {1} for topic with ID: {2} was not found."
    )]
    ConsumerGroupMemberNotFound(u32, Identifier, Identifier) = 5006,
    #[error(
        "Failed to create consumer group info file for ID: {0} for topic with ID: {1} for stream with ID: {2}."
    )]
    CannotCreateConsumerGroupInfo(usize, Identifier, Identifier) = 5007,
    #[error(
        "Failed to delete consumer group info file for ID: {0} for topic with ID: {1} for stream with ID: {2}."
    )]
    CannotDeleteConsumerGroupInfo(usize, Identifier, Identifier) = 5008,
    #[error(
        "Consumer group member with VSR client ID: {0} does not own partition: {1} at the current generation (rebalance in progress)."
    )]
    ConsumerGroupPartitionNotOwned(u128, u32) = 5009,
    #[error(
        "Too many consumer groups in this topic (limit {max})",
        max = CONSUMER_GROUP_OWNERS_MAX
    )]
    TooManyConsumerGroups = 5010,
    #[error("Base offset is missing")]
    MissingBaseOffsetRetainedMessageBatch = 6000,
    #[error("Last offset delta is missing")]
    MissingLastOffsetDeltaRetainedMessageBatch = 6001,
    #[error("Max timestamp is missing")]
    MissingMaxTimestampRetainedMessageBatch = 6002,
    #[error("Length is missing")]
    MissingLengthRetainedMessageBatch = 6003,
    #[error("Payload is missing")]
    MissingPayloadRetainedMessageBatch = 6004,
    #[error("Cannot read batch base offset")]
    CannotReadBatchBaseOffset = 7000,
    #[error("Cannot read batch length")]
    CannotReadBatchLength = 7001,
    #[error("Cannot read batch last offset delta")]
    CannotReadLastOffsetDelta = 7002,
    #[error("Cannot read batch maximum timestamp")]
    CannotReadMaxTimestamp = 7003,
    #[error("Cannot read batch payload")]
    CannotReadBatchPayload = 7004,
    #[error("Invalid connection string")]
    InvalidConnectionString = 8000,
    #[error("Snapshot file completion failed")]
    SnapshotFileCompletionFailed = 9000,
    #[error("Cannot serialize resource")]
    CannotSerializeResource = 10000,
    #[error("Cannot deserialize resource")]
    CannotDeserializeResource = 10001,
    #[error("Cannot read file")]
    CannotReadFile = 10002,
    #[error("Cannot read file metadata")]
    CannotReadFileMetadata = 10003,
    #[error("Cannot seek file")]
    CannotSeekFile = 10004,
    #[error("Cannot append to file")]
    CannotAppendToFile = 10005,
    #[error("Cannot write to file")]
    CannotWriteToFile = 10006,
    #[error("Cannot overwrite file")]
    CannotOverwriteFile = 10007,
    #[error("Cannot delete file")]
    CannotDeleteFile = 10008,
    #[error("Cannot sync file")]
    CannotSyncFile = 10009,
    #[error("Cannot read index offset")]
    CannotReadIndexOffset = 10010,
    #[error("Cannot read index position")]
    CannotReadIndexPosition = 10011,
    #[error("Cannot read index timestamp")]
    CannotReadIndexTimestamp = 10012,

    #[error("Timestamp out of range: {0}")]
    TimestampOutOfRange(u64) = 10013,

    #[error("Shard not found for stream ID: {0}, topic ID: {1}, partition ID: {2}")]
    ShardNotFound(usize, usize, usize) = 11000,
    #[error("Shard communication error")]
    ShardCommunicationError = 11001,

    #[error("Cannot bind to socket with addr: {0}")]
    CannotBindToSocket(String) = 12000,
    #[error("Task execution timeout")]
    TaskTimeout = 12001,

    #[error("IO error: {0}")]
    IoError(String) = 13000,

    #[error("VSR session already bound; reset before re-binding")]
    AlreadyAuthenticated = 14000,
    #[error("VSR session value {0} is invalid (must be non-zero)")]
    InvalidSession(u64) = 14001,
    /// Packed protocol versions, see `iggy_binary_protocol::ProtocolVersion`.
    /// Field order: `(client_version, server_min, server_max)`.
    #[error(
        "Incompatible binary protocol version: client {}, server accepts [{}, {}]",
        iggy_binary_protocol::ProtocolVersion(*.0),
        iggy_binary_protocol::ProtocolVersion(*.1),
        iggy_binary_protocol::ProtocolVersion(*.2)
    )]
    IncompatibleProtocolVersion(u32, u32, u32) = 14003,
    #[error("VSR session mismatch: requested {0}, server bound {1}")]
    SessionMismatch(u64, u64) = 14004,
    #[error("VSR request IDs exhausted; create a new client")]
    RequestIdExhausted = 14005,
    #[error("Operation {0} has an unknown outcome")]
    OperationUncertain(u64) = 14006,
    #[error("Lane blocked by operation {0} with an unknown outcome")]
    LaneBlocked(u64) = 14007,
    #[error("Operation {0} is not retained")]
    OperationNotRetained(u64) = 14008,
    /// Names the blocked partition of a multi-target request, or of any progress
    /// call prevented by the retained unknown outcome of a committing read: a
    /// fetch or a poll with `CommitPolicy::OnRead`.
    /// Field order: `(partition_id, operation_id)`.
    #[error("Lane of partition {0} blocked by operation {1} with an unknown outcome")]
    PartitionLaneBlocked(u32, u64) = 14009,
    /// A committing read, a fetch or a poll with `CommitPolicy::OnRead`,
    /// has no replayable receipt. Its local recovery ID survives session
    /// replacement. Only explicit abandonment frees progress.
    #[error("Read {0} has unknown progress, explicit abandonment is required")]
    FetchProgressUncertain(u64) = 14010,

    #[error("Cluster membership changed since the revision the request expected")]
    ClusterRevisionChanged = 15000,
    #[error("Cluster request identity was used with other parameters")]
    ClusterRequestMismatch = 15001,
    #[error("Another cluster operation is in progress")]
    ClusterOperationActive = 15002,
    #[error("Cluster operation not found")]
    ClusterOperationNotFound = 15003,
    #[error(
        "Cluster node slot or replica endpoint is held by a roster node, a pending admission or a bound node"
    )]
    ClusterNodeConflict = 15004,
    #[error("Cluster operation history is full")]
    ClusterHistoryFull = 15005,
    #[error("Joining a cluster requires replica authentication")]
    ClusterJoinRequiresAuth = 15006,
    #[error("Cluster admission refused")]
    ClusterAdmissionRefused = 15007,
    #[error("Cluster admission expiry is outside the allowed TTL window")]
    ClusterInvalidAdmissionExpiry = 15008,
    #[error("Partition move target is the partition's current voter set")]
    ClusterMoveTargetUnchanged = 15009,
    #[error("Partition move primary is not one of its target nodes")]
    ClusterMovePrimaryNotInTarget = 15010,
    #[error("Cluster node has no known storage incarnation")]
    ClusterNodeStorageUnknown = 15011,
    #[error("Partition configuration epoch cannot advance")]
    ClusterConfigurationEpochExhausted = 15012,
    #[error("Static cluster node slot is bound to another disk")]
    ClusterStaticDiskConflict = 15013,
    #[error("Cluster transition report contradicts its operation")]
    ClusterTransitionMismatch = 15014,
    #[error("Cluster transition report precedes the step it follows")]
    ClusterTransitionOutOfOrder = 15015,
    #[error("Cluster placement step was planned against an older operation revision")]
    ClusterPlacementStale = 15030,
    #[error("Cluster node is not a member of the cluster")]
    ClusterNodeUnknown = 15031,
    #[error("Cluster placement step breaks a placement rule")]
    ClusterPlacementRefused = 15032,
    #[error("Cluster spare node already stores partition copies")]
    ClusterSpareInUse = 15033,
    #[error("Cluster operation already finished")]
    ClusterOperationFinished = 15034,
    #[error("Cluster node is not a voter of the metadata group")]
    ClusterNotMetadataVoter = 15040,
    #[error("Cluster node is not a bound learner of the metadata group")]
    ClusterNotBoundLearner = 15041,
    #[error("Metadata group cannot lose its last voter")]
    ClusterMetadataGroupTooSmall = 15042,
    #[error("Metadata group primary is not one of its target voters")]
    ClusterMetadataPrimaryNotInTarget = 15043,
    #[error("Partition move target is not yet a voter of the metadata group")]
    ClusterMoveTargetNotMetadataVoter = 15044,
    #[error("Cluster node still stores partition copies")]
    ClusterNodeHoldsCopies = 15045,
    #[error(
        "Cluster node has no replica certificate pin, which this cluster requires of every voter"
    )]
    ClusterVoterCertificateUnpinned = 15046,
    #[error("Cluster node claims the store root until the claim moves to a successor")]
    ClusterStoreClaimHeld = 15051,
    #[error("Cluster node has store objects that it has not settled or handed to a successor")]
    ClusterStoreObjectsHeld = 15052,
    #[error("Release activation requires authenticated replica links")]
    ClusterActivationRequiresAuth = 15053,
    #[error("Release activation source level differs from the active cluster level")]
    ClusterActivationLevelMismatch = 15054,
    #[error("Release activation cancellation closed when dispatch was authorized")]
    ClusterActivationCancellationClosed = 15055,
    #[error("No node claims the store root required for release activation")]
    ClusterStoreAuthorityUnknown = 15056,
}

impl IggyError {
    pub fn as_code(&self) -> u32 {
        // SAFETY: SdkError specifies #[repr(u32)] representation.
        // https://doc.rust-lang.org/reference/items/enumerations.html#pointer-casting
        unsafe { *(self as *const Self as *const u32) }
    }

    pub fn as_string(&self) -> &'static str {
        self.into()
    }

    /// The retained operation that an `OperationUncertain`, `LaneBlocked`,
    /// `OperationNotRetained`, `PartitionLaneBlocked` or `FetchProgressUncertain`
    /// error names. A fetch identity supports abandonment only, never replay.
    pub fn operation_id(&self) -> Option<u64> {
        match self {
            IggyError::OperationUncertain(operation_id)
            | IggyError::LaneBlocked(operation_id)
            | IggyError::OperationNotRetained(operation_id)
            | IggyError::FetchProgressUncertain(operation_id)
            | IggyError::PartitionLaneBlocked(_, operation_id) => Some(*operation_id),
            _ => None,
        }
    }

    pub fn from_code(code: u32) -> Self {
        IggyError::from_repr(code).unwrap_or(IggyError::Error)
    }

    pub fn from_code_as_string(code: u32) -> &'static str {
        IggyErrorDiscriminants::from_repr(code)
            .map(|discriminant| discriminant.into())
            .unwrap_or("unknown error code")
    }
}

impl PartialEq for IggyError {
    fn eq(&self, other: &Self) -> bool {
        self.as_code() == other.as_code()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GROUP_NAME_ERROR_CODE: u32 = 5005;
    const RETAINED_OPERATION: u64 = 7;
    const BLOCKED_PARTITION: u32 = 3;

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn error_and_result_layout_on_x86_64() {
        const ERROR_SIZE: usize = 80;
        const ERROR_ALIGNMENT: usize = 16;
        assert_eq!(std::mem::size_of::<IggyError>(), ERROR_SIZE);
        assert_eq!(std::mem::align_of::<IggyError>(), ERROR_ALIGNMENT);
        assert_eq!(std::mem::size_of::<Result<(), IggyError>>(), ERROR_SIZE);
        assert_eq!(
            std::mem::align_of::<Result<(), IggyError>>(),
            ERROR_ALIGNMENT
        );
        assert_eq!(std::mem::size_of::<Result<usize, IggyError>>(), ERROR_SIZE);
        assert_eq!(
            std::mem::align_of::<Result<usize, IggyError>>(),
            ERROR_ALIGNMENT
        );
    }

    #[test]
    fn derived_sdk_error_discriminant_keeps_codes() {
        assert_eq!(
            GROUP_NAME_ERROR_CODE,
            IggyError::InvalidConsumerGroupName.as_code()
        );
        assert_eq!(
            GROUP_NAME_ERROR_CODE,
            IggyErrorDiscriminants::InvalidConsumerGroupName as u32
        );
    }

    #[test]
    fn static_str_uses_kebab_case() {
        assert_eq!(
            "invalid_consumer_group_name",
            IggyError::InvalidConsumerGroupName.as_string()
        )
    }

    #[test]
    fn gets_string_from_code() {
        assert_eq!(
            IggyError::InvalidConsumerGroupName.as_string(),
            IggyError::from_code_as_string(GROUP_NAME_ERROR_CODE)
        )
    }

    #[test]
    fn partitions_limit_reached_round_trips_by_code() {
        let error = IggyError::PartitionsLimitReached;
        assert_eq!(error.as_code(), 2022);
        assert_eq!(IggyError::from_code(2022), error);
        assert_eq!(IggyError::from_code_as_string(2022), error.as_string());
    }

    #[test]
    fn partition_resize_disabled_round_trips_by_code() {
        let error = IggyError::PartitionResizeDisabled;
        assert_eq!(error.as_code(), 2023);
        assert_eq!(IggyError::from_code(2023), error);
        assert_eq!(IggyError::from_code_as_string(2023), error.as_string());
    }

    #[test]
    fn too_many_consumer_offsets_round_trips_by_code() {
        let error = IggyError::TooManyConsumerOffsets;
        assert_eq!(error.as_code(), 3024);
        assert_eq!(IggyError::from_code(3024), error);
        assert_eq!(IggyError::from_code_as_string(3024), error.as_string());
    }

    #[test]
    fn request_too_old_round_trips_by_code() {
        let error = IggyError::RequestTooOld;
        assert_eq!(error.as_code(), 85);
        assert_eq!(IggyError::from_code(85), error);
        assert_eq!(IggyError::from_code_as_string(85), error.as_string());
    }

    #[test]
    fn given_pending_operation_errors_when_round_tripped_by_code_should_keep_codes_and_names() {
        let cases = [
            (IggyError::NotPrimary, 89, "not_primary"),
            (
                IggyError::DeferredPollCapacityExceeded,
                90,
                "deferred_poll_capacity_exceeded",
            ),
            (
                IggyError::OperationUncertain(RETAINED_OPERATION),
                14006,
                "operation_uncertain",
            ),
            (
                IggyError::LaneBlocked(RETAINED_OPERATION),
                14007,
                "lane_blocked",
            ),
            (
                IggyError::OperationNotRetained(RETAINED_OPERATION),
                14008,
                "operation_not_retained",
            ),
            (
                IggyError::PartitionLaneBlocked(BLOCKED_PARTITION, RETAINED_OPERATION),
                14009,
                "partition_lane_blocked",
            ),
            (
                IggyError::FetchProgressUncertain(RETAINED_OPERATION),
                14010,
                "fetch_progress_uncertain",
            ),
        ];
        for (error, code, name) in cases {
            assert_eq!(error.as_code(), code);
            assert_eq!(error.as_string(), name);
            assert_eq!(IggyError::from_code_as_string(code), name);
        }

        // `PartialEq` compares codes only, so the payload needs a pattern.
        assert!(matches!(IggyError::from_code(89), IggyError::NotPrimary));
        assert!(matches!(
            IggyError::from_code(90),
            IggyError::DeferredPollCapacityExceeded
        ));
        assert!(matches!(
            IggyError::from_code(14006),
            IggyError::OperationUncertain(0)
        ));
        assert!(matches!(
            IggyError::from_code(14007),
            IggyError::LaneBlocked(0)
        ));
        assert!(matches!(
            IggyError::from_code(14008),
            IggyError::OperationNotRetained(0)
        ));
        assert!(matches!(
            IggyError::from_code(14009),
            IggyError::PartitionLaneBlocked(0, 0)
        ));
        assert!(matches!(
            IggyError::from_code(14010),
            IggyError::FetchProgressUncertain(0)
        ));
    }

    #[test]
    fn given_recovery_errors_when_reading_operation_id_should_return_the_named_operation() {
        let cases = [
            (
                IggyError::OperationUncertain(RETAINED_OPERATION),
                Some(RETAINED_OPERATION),
            ),
            (IggyError::LaneBlocked(u64::MAX), Some(u64::MAX)),
            (IggyError::OperationNotRetained(0), Some(0)),
            (
                IggyError::FetchProgressUncertain(RETAINED_OPERATION),
                Some(RETAINED_OPERATION),
            ),
            (
                IggyError::PartitionLaneBlocked(BLOCKED_PARTITION, RETAINED_OPERATION),
                Some(RETAINED_OPERATION),
            ),
            (IggyError::NotPrimary, None),
        ];
        for (error, operation_id) in cases {
            assert_eq!(error.operation_id(), operation_id, "{error}");
        }
    }

    #[test]
    fn given_a_blocked_partition_lane_when_displayed_should_name_the_partition_and_the_operation() {
        let message =
            IggyError::PartitionLaneBlocked(BLOCKED_PARTITION, RETAINED_OPERATION).to_string();
        assert!(
            message.contains(&format!("partition {BLOCKED_PARTITION}")),
            "{message}"
        );
        assert!(
            message.contains(&format!("operation {RETAINED_OPERATION}")),
            "{message}"
        );
    }

    #[test]
    fn given_too_many_consumer_groups_when_displayed_should_name_the_per_topic_limit() {
        let message = IggyError::TooManyConsumerGroups.to_string();
        assert!(message.contains("topic"), "{message}");
        assert!(
            message.contains(&CONSUMER_GROUP_OWNERS_MAX.to_string()),
            "{message}"
        );
    }

    #[test]
    fn given_partition_not_owned_when_displayed_should_name_the_full_client_id() {
        const CLIENT_ID: u128 = (1 << 64) + 41;
        const PARTITION_ID: u32 = 3;
        let message =
            IggyError::ConsumerGroupPartitionNotOwned(CLIENT_ID, PARTITION_ID).to_string();
        assert!(message.contains(&CLIENT_ID.to_string()), "{message}");
    }
}
