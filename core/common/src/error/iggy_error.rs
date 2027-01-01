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
/// The error of every Iggy operation, on the server and in the SDKs.
///
/// Each variant has a fixed numeric code, its discriminant. Replies carry the
/// code on the wire, and every SDK maps it back to its own error type.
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
    /// A failure with no more specific code. It is the `Default` value, and
    /// [`IggyError::from_code`] returns it for a code that has no variant.
    #[default]
    #[error("Error")]
    Error = 1,
    /// A configuration value is out of range or does not fit another value, on
    /// the client or the server side.
    #[error("Invalid configuration")]
    InvalidConfiguration = 2,
    /// The request breaks a rule of its command, for example a field out of
    /// range, a count or length that does not match the bytes, or an operation
    /// that the receiver does not accept here.
    #[error("Invalid command")]
    InvalidCommand = 3,
    /// A field or a text does not have the expected form, for example a name
    /// that is not valid wire text or input that does not parse.
    #[error("Invalid format")]
    InvalidFormat = 4,
    /// The transport or the server does not offer this operation, for example a
    /// call that the HTTP API does not have.
    #[error("Feature is unavailable")]
    FeatureUnavailable = 5,
    /// An `Identifier` is malformed, has the wrong kind for its use, or a
    /// required id is missing.
    #[error("Invalid identifier")]
    InvalidIdentifier = 6,
    /// A semantic version text does not parse. Holds the text.
    #[error("Invalid version: {0}")]
    InvalidVersion(String) = 7,
    /// The client has no open connection, or the connection closed before the
    /// reply came.
    #[error("Disconnected")]
    Disconnected = 8,
    /// The client could not open a connection to the server, or the dial took
    /// longer than its timeout.
    #[error("Cannot establish connection")]
    CannotEstablishConnection = 9,
    /// The process could not create its base data directory. Holds the path.
    #[error("Cannot create base directory, Path: {0}")]
    CannotCreateBaseDirectory(String) = 10,
    /// The server could not create its runtime directory at boot. Holds the
    /// path.
    #[error("Cannot create runtime directory, Path: {0}")]
    CannotCreateRuntimeDirectory(String) = 11,
    /// The server could not remove the runtime directory of an earlier run at
    /// boot. Holds the path.
    #[error("Cannot remove runtime directory, Path: {0}")]
    CannotRemoveRuntimeDirectory(String) = 12,
    /// The server could not create its state directory or state log path at
    /// boot. Holds the path.
    #[error("Cannot create state directory, Path: {0}")]
    CannotCreateStateDirectory(String) = 13,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("State file not found")]
    StateFileNotFound = 14,
    /// A partition could not restore its retry protection from its checkpoint
    /// at load.
    #[error("State file corrupted")]
    StateFileCorrupted = 15,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds the checksum
    /// found, the expected checksum and the entry index.
    #[error("Invalid state entry checksum: {0}, expected: {1}, for index: {2}")]
    InvalidStateEntryChecksum(u64, u64, u64) = 16,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a path.
    #[error("Cannot open database, Path: {0}")]
    CannotOpenDatabase(String) = 19,
    /// A resource does not exist. Holds its key. The HTTP client maps a 404
    /// reply to it.
    #[error("Resource with key: {0} was not found.")]
    ResourceNotFound(String) = 20,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds the cause.
    #[error("Cannot close WebSocket connection")]
    CannotCloseWebSocketConnection(String) = 21,
    /// The session of the client is no longer valid, so the server refuses the
    /// request and evicts the connection with this reason. The client signs in
    /// again.
    #[error("Stale client")]
    StaleClient = 30,
    /// A TCP read, write or flush of the message bus failed, or a TLS handshake
    /// failed.
    #[error("TCP error")]
    TcpError = 31,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("QUIC error")]
    QuicError = 32,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Invalid server address")]
    InvalidServerAddress = 33,
    /// The local address that the client binds to does not parse.
    #[error("Invalid client address")]
    InvalidClientAddress = 34,
    /// An address is not a valid IP address with a port. Holds the host part
    /// and the port part.
    #[error("Invalid IP address: {0}:{1}")]
    InvalidIpAddress(String, String) = 35,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds the cause.
    #[error("Http error {0}")]
    HttpError(String) = 36,
    /// An HTTP API URL is not valid: wrong scheme, no host, or a part that the
    /// client does not accept. Holds the URL.
    #[error("Invalid API URL: {0}")]
    InvalidApiUrl(String) = 37,
    /// The request needs a signed-in session, and the connection has none.
    #[error("Unauthenticated")]
    Unauthenticated = 40,
    /// The signed-in user does not have the permission for the request. The
    /// HTTP client maps a 403 reply to it.
    #[error("Unauthorized")]
    Unauthorized = 41,
    /// Sign-in failed: the username and password, or the token, do not match.
    #[error("Invalid credentials")]
    InvalidCredentials = 42,
    /// A username is shorter or longer than a username may be, or it cannot
    /// stand in an HTTP path (`.` or `..`).
    #[error("Invalid username")]
    InvalidUsername = 43,
    /// A password is shorter or longer than a password may be.
    #[error("Invalid password")]
    InvalidPassword = 44,
    /// A user status code or text is not one of the known statuses.
    #[error("Invalid user status")]
    InvalidUserStatus = 45,
    /// A user with this name already exists, so the create was refused.
    #[error("User already exists")]
    UserAlreadyExists = 46,
    /// Sign-in was refused because the user is inactive.
    #[error("User inactive")]
    UserInactive = 47,
    /// The root user cannot be deleted. Holds the user id.
    #[error("Cannot delete user with ID: {0}")]
    CannotDeleteUser(u32) = 48,
    /// The permissions of the root user cannot change. Holds the user id.
    #[error("Cannot change permissions for user with ID: {0}")]
    CannotChangePermissions(u32) = 49,
    /// A personal access token name is empty, too long or has characters that a
    /// name cannot have.
    #[error("Invalid personal access token name")]
    InvalidPersonalAccessTokenName = 50,
    /// The user already has a personal access token with this name. Holds the
    /// token name and the user id.
    #[error("Personal access token: {0} for user with ID: {1} already exists")]
    PersonalAccessTokenAlreadyExists(String, u32) = 51,
    /// The user already holds the maximum number of personal access tokens.
    /// Holds the user id and the maximum.
    #[error("User with ID: {0} has reached the maximum number of personal access tokens: {1}")]
    PersonalAccessTokensLimitReached(u32, u32) = 52,
    /// Sign-in with a personal access token failed: the token is unknown or
    /// does not match.
    #[error("Invalid personal access token")]
    InvalidPersonalAccessToken = 53,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a token name and
    /// a user id.
    #[error("Personal access token: {0} for user with ID: {1} has expired.")]
    PersonalAccessTokenExpired(String, u32) = 54,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Users limit reached.")]
    UsersLimitReached = 55,
    /// A personal access token expiry is not valid, for example zero or a value
    /// that does not parse.
    #[error("Invalid personal access token expiry")]
    InvalidPersonalAccessTokenExpiry = 56,
    /// The outcome of the request is unknown: it may have committed. Only a
    /// retry with the same request id settles it. The HTTP API answers it with
    /// status 504.
    #[error("Request outcome unknown; it may have applied")]
    TransientNotCommitted = 57,
    /// This attempt was not taken in, for example while the cluster changes its
    /// primary or catches up. An earlier copy of the request may still commit,
    /// so a retry keeps the same request id. Any replica can take the retry.
    #[error("Request transiently not accepted; retry, on any replica")]
    TransientNotAccepted = 58,
    /// A retried request was already applied, and its reply is no longer
    /// cached. The server answers [`IggyError::RequestTooOld`] in that case,
    /// so it does not return this code. The code stays assigned, so that the
    /// SDK error tables keep their meaning.
    #[error("Request already applied; its reply is no longer available")]
    RequestAlreadyApplied = 59,
    /// The client is not connected to a server, so the call could not start.
    #[error("Not connected")]
    NotConnected = 61,
    /// The client shut down while the call was waiting, so the call ends.
    #[error("Client shutdown")]
    ClientShutdown = 63,
    /// The TLS server name in the client configuration is not a valid DNS name.
    #[error("Invalid TLS domain")]
    InvalidTlsDomain = 64,
    /// The TLS CA certificate file of the client configuration cannot be read.
    #[error("Invalid TLS certificate path")]
    InvalidTlsCertificatePath = 65,
    /// The TLS CA certificate of the client configuration does not parse, or
    /// the client cannot add it to its trust store.
    #[error("Invalid TLS certificate")]
    InvalidTlsCertificate = 66,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Failed to add certificate")]
    FailedToAddCertificate = 67,
    /// An encryption key or key list is not valid: no key while encryption is
    /// on, too many previous keys, a key that does not decode, the same key
    /// twice, or a wrapped stream key that does not decode.
    #[error("Invalid encryption key")]
    InvalidEncryptionKey = 70,
    /// Encryption of a payload or of a stream key failed.
    #[error("Cannot encrypt data")]
    CannotEncryptData = 71,
    /// Decryption of a payload or of a stream key failed: wrong key, a payload
    /// too short to hold its nonce and tag, or tampered bytes.
    #[error("Cannot decrypt data")]
    CannotDecryptData = 72,
    /// The JWT algorithm of the HTTP configuration is not one the server
    /// supports. Holds the configured name.
    #[error("Invalid JWT algorithm: {0}")]
    InvalidJwtAlgorithm(String) = 73,
    /// The JWT secret or key of the HTTP configuration is missing or not valid
    /// for the algorithm.
    #[error("Invalid JWT secret")]
    InvalidJwtSecret = 74,
    /// The HTTP client has no JWT for a request that needs a signed-in session.
    #[error("JWT is missing")]
    JwtMissing = 75,
    /// The server failed to sign a JWT for a sign-in on the HTTP API.
    #[error("Cannot generate JWT")]
    CannotGenerateJwt = 76,
    /// An HTTP request that needs a signed-in session carries no access token,
    /// or the HTTP client has none to send.
    #[error("Access token is missing")]
    AccessTokenMissing = 77,
    /// The server refused a JWT: it names a key that its trusted issuer does
    /// not publish, or it is a trusted-issuer token sent for a refresh.
    #[error("Invalid access token")]
    InvalidAccessToken = 78,
    /// The server could not fetch or read the JWKS document of a trusted
    /// issuer. Holds the cause.
    #[error("Cannot fetch JWKS from URL: {0}")]
    CannotFetchJwks(String) = 79,
    /// A byte size is not valid: a size text that does not parse, or a poll
    /// byte limit too small to hold the reply header or the first message.
    #[error("Invalid size bytes")]
    InvalidSizeBytes = 80,
    /// A payload or a header value that is read as text is not valid UTF-8.
    #[error("Invalid UTF-8")]
    InvalidUtf8 = 81,
    /// Bytes that hold a number are too short or malformed, for example a
    /// truncated little-endian field.
    #[error("Invalid number encoding")]
    InvalidNumberEncoding = 82,
    /// A CLI header value does not parse as a boolean.
    #[error("Invalid boolean value")]
    InvalidBooleanValue = 83,
    /// A number text does not parse into the type it must have, for example a
    /// CLI header value.
    #[error("Invalid number value")]
    InvalidNumberValue = 84,
    /// The request id is below the deduplication window of the session. Its
    /// outcome is unknown, and a resend may write twice.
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
    /// [`Self::PartitionHistoryChanged`] instead. A `CreateConsumerGroup`
    /// that names a topic revision commits this when the topic of its id is
    /// another incarnation.
    #[error("The partition history is no longer available; this request cannot execute again")]
    HistoryUnavailable = 87,
    /// A committed lifecycle operation on the same stream or topic is still in
    /// progress and blocks this change. Retry as a new request.
    #[error("A committed lifecycle operation prevents this mutation. Retry as a new request.")]
    LifecycleBusy = 88,
    /// A backup replica got a request that only the primary of its replica
    /// group takes. Retry on the primary.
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
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a client id.
    #[error("Client with ID: {0} was not found.")]
    ClientNotFound(u32) = 100,
    /// The session id of the HTTP request belongs to another user. A retry gets
    /// the same answer.
    #[error("Invalid client ID")]
    InvalidClientId = 101,
    /// The peer closed the connection: a read of the message bus reached the
    /// end of the stream.
    #[error("Connection closed")]
    ConnectionClosed = 206,
    /// A user header kind text is not a known kind. Holds the text.
    #[error("Cannot parse header kind from {0}")]
    CannotParseHeaderKind(String) = 209,
    /// The HTTP API answered with a status that has no own error. Holds the
    /// status code and the body.
    #[error("HTTP response error, status: {0}, body: {1}")]
    HttpResponseError(u16, String) = 300,
    /// The HTTP client could not build or send a request.
    #[error("Invalid HTTP request")]
    InvalidHttpRequest = 301,
    /// The HTTP client could not decode the JSON body of a reply.
    #[error("Invalid JSON response")]
    InvalidJsonResponse = 302,
    /// The HTTP client could not read the binary body of a reply.
    #[error("Invalid bytes response")]
    InvalidBytesResponse = 303,
    /// The QUIC client got a reply shorter than a frame header.
    #[error("Empty response")]
    EmptyResponse = 304,
    /// The QUIC client could not create its local endpoint.
    #[error("Cannot create endpoint")]
    CannotCreateEndpoint = 305,
    /// A URL does not parse, for example the API URL of the HTTP client.
    #[error("Cannot parse URL")]
    CannotParseUrl = 306,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("WebSocket error")]
    WebSocketError = 400,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("WebSocket connection error")]
    WebSocketConnectionError = 401,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("WebSocket close error")]
    WebSocketCloseError = 402,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("WebSocket receive error")]
    WebSocketReceiveError = 403,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("WebSocket send error")]
    WebSocketSendError = 404,
    /// The server could not create its streams directory at boot. Holds the
    /// path.
    #[error("Cannot create streams directory, Path: {0}")]
    CannotCreateStreamsDirectory(String) = 1000,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id and a
    /// path.
    #[error("Cannot create stream with ID: {0} directory, Path: {1}")]
    CannotCreateStreamDirectory(u32, String) = 1001,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id.
    #[error("Failed to create stream info file for stream with ID: {0}")]
    CannotCreateStreamInfo(u32) = 1002,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id.
    #[error("Failed to update stream info for stream with ID: {0}")]
    CannotUpdateStreamInfo(u32) = 1003,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id.
    #[error("Failed to open stream info file for stream with ID: {0}")]
    CannotOpenStreamInfo(u32) = 1004,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id.
    #[error("Failed to read stream info file for stream with ID: {0}")]
    CannotReadStreamInfo(u32) = 1005,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id.
    #[error("Failed to create stream with ID: {0}")]
    CannotCreateStream(u32) = 1006,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id.
    #[error("Failed to delete stream with ID: {0}")]
    CannotDeleteStream(u32) = 1007,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id.
    #[error("Failed to delete stream directory with ID: {0}")]
    CannotDeleteStreamDirectory(u32) = 1008,
    /// No stream has this id. Holds the identifier that the request named.
    #[error("Stream with ID: {0} was not found.")]
    StreamIdNotFound(Identifier) = 1009,
    /// No stream has this name. Holds the name.
    #[error("Stream with name: {0} was not found.")]
    StreamNameNotFound(String) = 1010,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a path.
    #[error("Stream with directory {0} was not found.")]
    StreamDirectoryNotFound(String) = 1011,
    /// Another stream already has this name, so the create or rename was
    /// refused. Holds the name.
    #[error("Stream with name: {0} already exists.")]
    StreamNameAlreadyExists(String) = 1012,
    /// A stream name is empty, longer than the name limit, or not valid wire
    /// text.
    #[error("Invalid stream name")]
    InvalidStreamName = 1013,
    /// A stream id is out of range, or a fixed stream id that a shadow stream
    /// asks for belongs to another stream.
    #[error("Invalid stream ID")]
    InvalidStreamId = 1014,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read streams")]
    CannotReadStreams = 1015,
    /// The maximum topic size is smaller than the segment size. Holds the
    /// maximum topic size and the segment size.
    #[error(
        "Max topic size cannot be lower than segment size. Max topic size: {0} < segment size: {1}."
    )]
    InvalidTopicSize(MaxTopicSize, IggyByteSize) = 1019,
    /// The cluster holds the maximum number of streams, so no new stream id is
    /// free.
    #[error("Too many streams")]
    TooManyStreams = 1020,
    /// The stream is a shadow of a stream of another cluster, so it takes no
    /// writes and no changes from clients.
    #[error("The stream is a shadow of another cluster's stream and takes no writes")]
    ShadowStreamReadOnly = 1021,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id and a
    /// path.
    #[error("Cannot create topics directory for stream with ID: {0}, Path: {1}")]
    CannotCreateTopicsDirectory(Identifier, String) = 2000,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a topic id, a
    /// stream id and a path.
    #[error("Failed to create directory for topic with ID: {0} for stream with ID: {1}, Path: {2}")]
    CannotCreateTopicDirectory(usize, usize, String) = 2001,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a topic id and a
    /// stream id.
    #[error("Failed to create topic info file for topic with ID: {0} for stream with ID: {1}.")]
    CannotCreateTopicInfo(u32, u32) = 2002,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a topic id and a
    /// stream id.
    #[error("Failed to update topic info for topic with ID: {0} for stream with ID: {1}.")]
    CannotUpdateTopicInfo(u32, u32) = 2003,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a topic id and a
    /// stream id.
    #[error("Failed to open topic info file for topic with ID: {0} for stream with ID: {1}.")]
    CannotOpenTopicInfo(u32, u32) = 2004,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a topic id and a
    /// stream id.
    #[error("Failed to read topic info file for topic with ID: {0} for stream with ID: {1}.")]
    CannotReadTopicInfo(u32, u32) = 2005,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a topic id and a
    /// stream id.
    #[error("Failed to create topic with ID: {0} for stream with ID: {1}.")]
    CannotCreateTopic(u32, u32) = 2006,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a topic id and a
    /// stream id.
    #[error("Failed to delete topic with ID: {0} for stream with ID: {1}.")]
    CannotDeleteTopic(u32, u32) = 2007,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a topic id, a
    /// stream id and a path.
    #[error("Failed to delete topic directory with ID: {0} for stream with ID: {1}, Path: {2}")]
    CannotDeleteTopicDirectory(u32, u32, String) = 2008,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot poll topic")]
    CannotPollTopic = 2009,
    /// No topic has this id in the stream. Holds the topic and the stream
    /// identifiers.
    #[error("Topic with ID: {0} for stream with ID: {1} was not found.")]
    TopicIdNotFound(Identifier, Identifier) = 2010,
    /// No topic has this name in the stream. Holds the topic name and the
    /// stream identifier as text.
    #[error("Topic with name: {0} for stream with ID: {1} was not found.")]
    TopicNameNotFound(String, String) = 2011,
    /// Another topic of the stream already has this name, so the create or
    /// rename was refused. Holds the name and the stream identifier.
    #[error("Topic with name: {0} for stream with ID: {1} already exists.")]
    TopicNameAlreadyExists(String, Identifier) = 2013,
    /// A topic name is empty, longer than the name limit, or not valid wire
    /// text.
    #[error("Invalid topic name")]
    InvalidTopicName = 2014,
    /// A request asks for more partitions than one request or one topic may
    /// have. A smaller count clears it.
    #[error("Too many partitions")]
    TooManyPartitions = 2015,
    /// A fixed topic id that a restored or shadow topic asks for cannot be
    /// used.
    #[error("Invalid topic ID")]
    InvalidTopicId = 2016,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id.
    #[error("Cannot read topics for stream with ID: {0}")]
    CannotReadTopics(u32) = 2017,
    /// The replication factor of a topic is zero or above the number of nodes
    /// in the cluster.
    #[error("Invalid replication factor")]
    InvalidReplicationFactor = 2018,
    /// The partitions of a create do not fit: a partition id overflows, or the
    /// ids are not in rising order.
    #[error("Invalid partitions count")]
    InvalidPartitionsCount = 2019,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a path.
    #[error("Topic directory: {0} not found")]
    TopicDirectoryNotFound(String) = 2020,
    /// The stream holds the maximum number of topics, so no new topic id is
    /// free.
    #[error("Too many topics")]
    TooManyTopics = 2021,
    /// The new partitions would take the cluster above its partition limit,
    /// `[metadata] partitions_max`.
    #[error("Partitions limit reached, raise [metadata] partitions_max")]
    PartitionsLimitReached = 2022,
    /// The partition resize policy of the topic does not allow this change of
    /// its partition count.
    #[error("Partition resizing is disabled for this fixed topic")]
    PartitionResizeDisabled = 2023,
    /// The server could not create the storage of a partition. Holds the
    /// partition, stream and topic ids.
    #[error("Cannot create partition with ID: {0} for stream with ID: {1} and topic with ID: {2}")]
    CannotCreatePartition(usize, usize, usize) = 3000,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream id and a
    /// topic id.
    #[error(
        "Failed to create directory for partitions for stream with ID: {0} and topic with ID: {1}"
    )]
    CannotCreatePartitionsDirectory(usize, usize) = 3001,
    /// The server could not create the directory of a partition. Holds the
    /// partition, stream and topic ids.
    #[error(
        "Failed to create directory for partition with ID: {0} for stream with ID: {1} and topic with ID: {2}"
    )]
    CannotCreatePartitionDirectory(usize, usize, usize) = 3002,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot open partition log file")]
    CannotOpenPartitionLogFile = 3003,
    /// The server could not list the partition directories of a topic.
    #[error("Cannot read partitions directories.")]
    CannotReadPartitions = 3004,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a partition id
    /// and the stream and topic identifiers.
    #[error(
        "Failed to delete partition with ID: {0} for stream with ID: {1} and topic with ID: {2}"
    )]
    CannotDeletePartition(usize, Identifier, Identifier) = 3005,
    /// The server could not delete the directory of a partition. Holds the
    /// partition, stream and topic ids.
    #[error(
        "Failed to delete partition directory with ID: {0} for stream with ID: {1} and topic with ID: {2}"
    )]
    CannotDeletePartitionDirectory(usize, usize, usize) = 3006,
    /// The topic has no partition with this id. Holds the partition id and the
    /// topic and stream identifiers.
    #[error("Partition with ID: {0} for topic with ID: {1} for stream with ID: {2} was not found.")]
    PartitionNotFound(usize, Identifier, Identifier) = 3007,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a topic and a
    /// stream identifier.
    #[error("Topic with ID: {0} for stream with ID: {1} has no partitions.")]
    NoPartitions(Identifier, Identifier) = 3008,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a topic and a
    /// stream identifier.
    #[error("Cannot read partitions for topic with ID: {0} for stream with ID: {1}")]
    TopicFull(Identifier, Identifier) = 3009,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a path.
    #[error("Failed to delete consumer offsets directory for path: {0}")]
    CannotDeleteConsumerOffsetsDirectory(String) = 3010,
    /// The server could not delete a stored consumer offset file. Holds the
    /// path.
    #[error("Failed to delete consumer offset file for path: {0}")]
    CannotDeleteConsumerOffsetFile(String) = 3011,
    /// The server could not create the directory for stored consumer offsets.
    /// Holds the path.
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
    /// The server could not read the stored consumer offsets of a partition.
    /// Holds the path.
    #[error("Failed to read consumers offsets from path: {0}")]
    CannotReadConsumerOffsets(String) = 3020,
    /// The consumer has no stored offset in the partition. Holds the consumer
    /// id.
    #[error("Consumer offset for consumer with ID: {0} was not found.")]
    ConsumerOffsetNotFound(usize) = 3021,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a consumer
    /// identifier.
    #[error("Failed to resolve consumer with ID: {0}")]
    NotResolvedConsumer(Identifier) = 3022,
    /// The server could not open a stored consumer offsets file. Holds the
    /// path.
    #[error("Cannot open consumer offsets file for path: {0}")]
    CannotOpenConsumerOffsetsFile(String) = 3023,
    /// The partition holds the maximum number of consumer offsets: either
    /// `[partition] consumer_offsets_max` for local offsets, or the fixed
    /// 4,096 positions per consumer kind on a geo or shadow partition.
    #[error(
        "Consumer offset limit reached for partition. Raise [partition] consumer_offsets_max for local offsets. Geo and shadow partitions hold at most 4096 positions per consumer kind"
    )]
    TooManyConsumerOffsets = 3024,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Segment not found")]
    SegmentNotFound = 4000,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a start offset
    /// and a partition id.
    #[error("Segment with start offset: {0} and partition with ID: {1} is closed")]
    SegmentClosed(u64, usize) = 4001,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a size in bytes.
    #[error("Segment size is invalid")]
    InvalidSegmentSize(u64) = 4002,
    /// The server could not create the messages file of a new segment. Holds
    /// the path.
    #[error("Failed to create segment log file for Path: {0}.")]
    CannotCreateSegmentLogFile(String) = 4003,
    /// The server could not create the index file of a new segment. Holds the
    /// path.
    #[error("Failed to create segment index file for Path: {0}.")]
    CannotCreateSegmentIndexFile(String) = 4004,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a path.
    #[error("Failed to create segment time index file for Path: {0}.")]
    CannotCreateSegmentTimeIndexFile(String) = 4005,
    /// The server could not write messages to the segment files of a partition.
    #[error("Cannot save messages to segment.")]
    CannotSaveMessagesToSegment = 4006,
    /// The server could not write index entries to the index file of a segment.
    #[error("Cannot save index to segment.")]
    CannotSaveIndexToSegment = 4007,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot save time index to segment.")]
    CannotSaveTimeIndexToSegment = 4008,
    /// A message count is not valid: zero where at least one message is needed,
    /// too large for its field, a poll `min_count` outside its allowed range,
    /// or a batch whose index count differs from its message count.
    #[error("Invalid messages count")]
    InvalidMessagesCount = 4009,
    /// A partition refused to append a batch because the batch does not fit the
    /// state of the partition, for example its placement or its offsets.
    #[error("Cannot append message")]
    CannotAppendMessage = 4010,
    /// A stored or received message batch does not decode, or its offsets run
    /// past what it holds.
    #[error("Cannot read message")]
    CannotReadMessage = 4011,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read message ID")]
    CannotReadMessageId = 4012,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read message state")]
    CannotReadMessageState = 4013,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read message timestamp")]
    CannotReadMessageTimestamp = 4014,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read headers length")]
    CannotReadHeadersLength = 4015,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read headers payload")]
    CannotReadHeadersPayload = 4016,
    /// The encoded user headers of a message are larger than the user headers
    /// limit.
    #[error("Too big headers payload")]
    TooBigUserHeaders = 4017,
    /// A user header key is not valid, for example empty or longer than a key
    /// may be.
    #[error("Invalid header key")]
    InvalidHeaderKey = 4018,
    /// A user header value, or an option value in header form, is not valid for
    /// its kind or does not convert to the type asked for.
    #[error("Invalid header value")]
    InvalidHeaderValue = 4019,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read message length")]
    CannotReadMessageLength = 4020,
    /// The poll decoders raise it for a message record that does not decode:
    /// a batch or message header is malformed, or the parts of a record run
    /// past the bytes that hold it.
    #[error("Cannot read message payload")]
    CannotReadMessagePayload = 4021,
    /// A message payload exceeds its size limit or an HTTP batch exceeds the u32 index range.
    #[error("Too big message payload")]
    TooBigMessagePayload = 4022,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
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
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read message checksum")]
    CannotReadMessageChecksum = 4026,
    /// The stored checksum of a message does not match the checksum of its
    /// bytes. Holds the stored checksum, the computed checksum and the offset.
    #[error("Invalid message checksum: {0}, expected: {1}, for offset: {2}")]
    InvalidMessageChecksum(u64, u64, u64) = 4027,
    /// The partitioning value of a send is longer than 255 bytes, or empty for
    /// a kind that needs a value.
    #[error("Invalid key value length")]
    InvalidKeyValueLength = 4028,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a description.
    #[error("Command length error: {0}")]
    CommandLengthError(String) = 4029,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a count.
    #[error("Incorrect Segments Count size: {0}")]
    InvalidSegmentsCount(u32) = 4030,
    /// A batch that a client sends has an index entry with an offset that is
    /// not zero. Holds the offset and the index position.
    #[error("Non-zero offset: {0} at index: {1}")]
    NonZeroOffset(u64, u32) = 4031,
    /// A batch that a client sends has an index entry with a timestamp that is
    /// not zero. Holds the timestamp and the index position.
    #[error("Non-zero timestamp: {0} at index: {1}")]
    NonZeroTimestamp(u64, u32) = 4032,
    /// A batch has no index entry or no message at this position. Holds the
    /// position.
    #[error("Missing index: {0}")]
    MissingIndex(u32) = 4033,
    /// The index bytes of a batch are not a whole number of 16-byte entries.
    /// Holds the size in bytes.
    #[error("Invalid indexes byte size: {0}B, should be divisible by 16")]
    InvalidIndexesByteSize(u32) = 4034,
    /// The index entry count of a batch differs from its message count. Holds
    /// both counts.
    #[error("Invalid indexes count: {0}, expected: {1}")]
    InvalidIndexesCount(u32, u32) = 4035,
    /// The sum of the message sizes of a batch differs from the size of its
    /// message bytes. Holds both sizes in bytes.
    #[error("Invalid messages byte size: {0}B, expected: {1}B")]
    InvalidMessagesSize(u32, u32) = 4036,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a size and the
    /// expected size in bytes.
    #[error("Too small message: {0}B, expected: {1}B")]
    TooSmallMessage(u32, u32) = 4037,
    /// The origin timestamp of a message is later than that of the first
    /// message of its batch by more than the batch limit allows. Holds the
    /// delta in microseconds.
    #[error("Invalid message timestamp delta: {0} microseconds exceeds the per-batch limit")]
    InvalidMessageTimestampDelta(u64) = 4038,
    /// The stored checksum of a batch does not match the checksum of its bytes.
    /// Holds the stored checksum, the computed checksum and the base offset.
    #[error("Invalid batch checksum: {0}, expected: {1}, for base offset: {2}")]
    InvalidBatchChecksum(u64, u64, u64) = 4039,
    /// A user header kind code is not a known kind. Holds the code.
    #[error("Invalid header kind code: {0}")]
    InvalidHeaderKind(u8) = 4040,
    /// The key is only populated where the error text itself travels, which
    /// today means HTTP. A binary transport sends the code alone, so a client
    /// rebuilding this variant from it renders an empty key; `DescribeOptions`
    /// is what tells that client which keys exist.
    #[error("Unsupported option key: {0}")]
    UnsupportedOptionKey(String) = 4041,
    /// An option has a value that the option does not accept. Holds the option
    /// key.
    #[error("Invalid option value for key: {0}")]
    InvalidOptionValue(String) = 4042,
    /// An options block is above one of its limits, such as the entry count or
    /// the encoded size. Holds a description of the limit.
    #[error("Options block exceeds its limits: {0}")]
    OptionsBlockTooLarge(String) = 4043,
    /// The Python SDK returns it when its producer has no connected client. The
    /// server and the Rust SDK do not return it.
    #[error("Cannot sed messages due to client disconnection")]
    CannotSendMessagesDueToClientDisconnection = 4050,
    /// The background producer could not take a batch, because its buffer or
    /// its send workers are closed.
    #[error("Background send error")]
    BackgroundSendError = 4051,
    /// The background producer waited longer than its timeout for free buffer
    /// space.
    #[error("Background send timeout")]
    BackgroundSendTimeout = 4052,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Background send buffer is full")]
    BackgroundSendBufferFull = 4053,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Background worker disconnected")]
    BackgroundWorkerDisconnected = 4054,
    /// A batch does not fit the buffer of the background producer: it is larger
    /// than the buffer, or the buffer is full and the producer is set to fail
    /// at once.
    #[error("Background send buffer overflow")]
    BackgroundSendBufferOverflow = 4055,
    /// A producer send failed. Holds the cause, the messages that no
    /// confirmation covers, and the confirmations of the parts that committed.
    #[error("Producer send failed")]
    ProducerSendFailed {
        /// The error that stopped the send.
        cause: Box<Self>,
        /// The messages of the send that no confirmation covers, in send order.
        failed: Arc<Vec<IggyMessage>>,
        /// How many messages at the start of `failed` may have committed: those
        /// carried by an `OperationUncertain` or `TransientNotCommitted` cause,
        /// or by a `LaneBlocked` cause when another operation blocked an
        /// idempotent retry after an earlier attempt lost its reply. Zero for
        /// any other cause.
        uncertain: usize,
        /// Confirmations of the chunks that committed before `cause`; the
        /// durable prefix of a send that was split into several requests.
        committed: Arc<Vec<SendMessagesConfirmationResponse>>,
        /// The stream of the producer, as its configuration names it.
        stream_name: Box<str>,
        /// The topic of the producer, as its configuration names it.
        topic_name: Box<str>,
    } = 4056,
    /// The producer is closed and takes no more messages.
    #[error("Producer closed")]
    ProducerClosed = 4057,
    /// An offset cannot be used, for example a stored consumer offset at the
    /// top of the range that has no next offset. Holds the offset.
    #[error("Invalid offset: {0}")]
    InvalidOffset(u64) = 4100,
    /// The reserved field of a message header is not zero. Holds the value
    /// found.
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
    /// A request tries to change the username or the status of the root user.
    /// Only the root user may do that, and it can never make itself inactive.
    #[error("Cannot modify root user")]
    CannotModifyRootUser = 4108,
    /// The free space on the data disk of the partition primary, minus the
    /// space this batch needs, would be below `[node] free_space_reserve`, so
    /// the primary refuses the batch. The partition commits nothing of it, so a
    /// resend is safe. A topic in the `geo` mode stores the batch in the object
    /// store before this check, so an origin recovery with
    /// `[geo] recover_unproven` can take back the refused batch and its resend.
    /// The refusal lasts until space is freed or the reserve is lowered.
    #[error(
        "Free space on the data disk would fall below [node] free_space_reserve with this batch; retry after backoff on the same replica"
    )]
    FreeSpaceReserveReached = 4109,
    /// The topic has no consumer group with this id. Holds the group and the
    /// topic identifiers.
    #[error("Consumer group with ID: {0} for topic with ID: {1} was not found.")]
    ConsumerGroupIdNotFound(Identifier, Identifier) = 5000,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Invalid consumer group ID")]
    InvalidConsumerGroupId = 5002,
    /// The topic has no consumer group with this name. Holds the name and the
    /// topic identifier.
    #[error("Consumer group with name: {0} for topic with ID: {1} was not found.")]
    ConsumerGroupNameNotFound(String, Identifier) = 5003,
    /// Another consumer group of the topic already has this name. Holds the
    /// name and the topic identifier.
    #[error("Consumer group with name: {0} for topic with ID: {1} already exists.")]
    ConsumerGroupNameAlreadyExists(String, Identifier) = 5004,
    /// A consumer group name is empty, longer than the name limit, or not valid
    /// wire text.
    #[error("Invalid consumer group name")]
    InvalidConsumerGroupName = 5005,
    /// The client is not a member of the consumer group. Holds the client id
    /// and the group and topic identifiers.
    #[error(
        "Consumer group member with client ID: {0} for group with ID: {1} for topic with ID: {2} was not found."
    )]
    ConsumerGroupMemberNotFound(u32, Identifier, Identifier) = 5006,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a group id and
    /// the topic and stream identifiers.
    #[error(
        "Failed to create consumer group info file for ID: {0} for topic with ID: {1} for stream with ID: {2}."
    )]
    CannotCreateConsumerGroupInfo(usize, Identifier, Identifier) = 5007,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a group id and
    /// the topic and stream identifiers.
    #[error(
        "Failed to delete consumer group info file for ID: {0} for topic with ID: {1} for stream with ID: {2}."
    )]
    CannotDeleteConsumerGroupInfo(usize, Identifier, Identifier) = 5008,
    /// A consumer group member asked for a partition that it does not own at
    /// the current generation of the group, for example during a rebalance.
    /// Holds the client id and the partition id.
    #[error(
        "Consumer group member with VSR client ID: {0} does not own partition: {1} at the current generation (rebalance in progress)."
    )]
    ConsumerGroupPartitionNotOwned(u128, u32) = 5009,
    /// The topic holds the maximum number of consumer groups.
    #[error(
        "Too many consumer groups in this topic (limit {max})",
        max = CONSUMER_GROUP_OWNERS_MAX
    )]
    TooManyConsumerGroups = 5010,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Base offset is missing")]
    MissingBaseOffsetRetainedMessageBatch = 6000,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Last offset delta is missing")]
    MissingLastOffsetDeltaRetainedMessageBatch = 6001,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Max timestamp is missing")]
    MissingMaxTimestampRetainedMessageBatch = 6002,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Length is missing")]
    MissingLengthRetainedMessageBatch = 6003,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Payload is missing")]
    MissingPayloadRetainedMessageBatch = 6004,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read batch base offset")]
    CannotReadBatchBaseOffset = 7000,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read batch length")]
    CannotReadBatchLength = 7001,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read batch last offset delta")]
    CannotReadLastOffsetDelta = 7002,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read batch maximum timestamp")]
    CannotReadMaxTimestamp = 7003,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read batch payload")]
    CannotReadBatchPayload = 7004,
    /// A connection string does not parse: wrong prefix, missing credentials or
    /// address, or an option that the transport does not know or accept.
    #[error("Invalid connection string")]
    InvalidConnectionString = 8000,
    /// The server could not produce a snapshot archive, for example because
    /// another snapshot is in progress or its collector could not start.
    #[error("Snapshot file completion failed")]
    SnapshotFileCompletionFailed = 9000,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot serialize resource")]
    CannotSerializeResource = 10000,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot deserialize resource")]
    CannotDeserializeResource = 10001,
    /// The server could not open or read a file of its storage.
    #[error("Cannot read file")]
    CannotReadFile = 10002,
    /// The server could not read the metadata of a file of its storage, such as
    /// its size.
    #[error("Cannot read file metadata")]
    CannotReadFileMetadata = 10003,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot seek file")]
    CannotSeekFile = 10004,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot append to file")]
    CannotAppendToFile = 10005,
    /// The server could not write a file of its storage.
    #[error("Cannot write to file")]
    CannotWriteToFile = 10006,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot overwrite file")]
    CannotOverwriteFile = 10007,
    /// The server could not delete a file of its storage.
    #[error("Cannot delete file")]
    CannotDeleteFile = 10008,
    /// The server could not make a file or a directory of its storage durable
    /// on disk.
    #[error("Cannot sync file")]
    CannotSyncFile = 10009,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read index offset")]
    CannotReadIndexOffset = 10010,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read index position")]
    CannotReadIndexPosition = 10011,
    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning.
    #[error("Cannot read index timestamp")]
    CannotReadIndexTimestamp = 10012,

    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a timestamp.
    #[error("Timestamp out of range: {0}")]
    TimestampOutOfRange(u64) = 10013,

    /// The server and the Rust SDK do not return it. The code stays assigned,
    /// so that the SDK error tables keep their meaning. Holds a stream, a topic
    /// and a partition id.
    #[error("Shard not found for stream ID: {0}, topic ID: {1}, partition ID: {2}")]
    ShardNotFound(usize, usize, usize) = 11000,
    /// A request between the shards of a server got no answer in time, or the
    /// answering side went away.
    #[error("Shard communication error")]
    ShardCommunicationError = 11001,

    /// A server listener could not bind its socket. Holds the address.
    #[error("Cannot bind to socket with addr: {0}")]
    CannotBindToSocket(String) = 12000,
    /// A heartbeat ping of the HTTP client took longer than the heartbeat
    /// interval.
    #[error("Task execution timeout")]
    TaskTimeout = 12001,

    /// A listener of the server could not start: a socket call failed, a TLS or
    /// QUIC server config did not build, or the random source failed. Holds the
    /// cause.
    #[error("IO error: {0}")]
    IoError(String) = 13000,

    /// The connection is already bound to another user, client or session, so
    /// it cannot bind again before a reset.
    #[error("VSR session already bound; reset before re-binding")]
    AlreadyAuthenticated = 14000,
    /// A session value is zero, which no session may have. Holds the value.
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
    /// The connection is bound to one session, and a request names another.
    /// Holds the two session values.
    #[error("VSR session mismatch: requested {0}, server bound {1}")]
    SessionMismatch(u64, u64) = 14004,
    /// The client used every request id of its session. Create a new client.
    #[error("VSR request IDs exhausted; create a new client")]
    RequestIdExhausted = 14005,
    /// The outcome of an operation is unknown. The client keeps its request for
    /// a replay. Holds the request id, which `Client::resolve_operation` takes.
    #[error("Operation {0} has an unknown outcome")]
    OperationUncertain(u64) = 14006,
    /// An earlier operation with an unknown outcome blocks the lane of this
    /// request, so the client did not send it. Holds the request id of the
    /// blocking operation.
    #[error("Lane blocked by operation {0} with an unknown outcome")]
    LaneBlocked(u64) = 14007,
    /// The client no longer holds the operation, so its outcome cannot be found
    /// through this client. Holds the request id.
    #[error("Operation {0} is not retained")]
    OperationNotRetained(u64) = 14008,
    /// Names the blocked partition of a multi-target request, or of any progress
    /// call prevented by the retained unknown outcome of a committing read: a
    /// fetch or a poll with `CommitPolicy::OnRead`.
    /// Field order: `(partition_id, operation_id)`.
    #[error("Lane of partition {0} blocked by operation {1} with an unknown outcome")]
    PartitionLaneBlocked(u32, u64) = 14009,
    /// A committing read has no replayable receipt. While its outcome is unknown, the client
    /// blocks progress on the affected partitions even across sessions. A definitive late binary
    /// reply or `abandon_operation` releases the block.
    #[error("Read {0} may have advanced the stored offset")]
    FetchProgressUncertain(u64) = 14010,

    /// A cluster change named a membership revision that is no longer the
    /// current one. Read the cluster again and send a new request.
    #[error("Cluster membership changed since the revision the request expected")]
    ClusterRevisionChanged = 15000,
    /// A cluster change reuses the request id of an earlier change with other
    /// parameters.
    #[error("Cluster request identity was used with other parameters")]
    ClusterRequestMismatch = 15001,
    /// Another cluster change is still in progress, so a new one cannot start.
    #[error("Another cluster operation is in progress")]
    ClusterOperationActive = 15002,
    /// No cluster change has this operation id.
    #[error("Cluster operation not found")]
    ClusterOperationNotFound = 15003,
    /// The node slot or the replica endpoint of a cluster change is held by a
    /// roster node, a pending admission or a bound node, or no slot is free.
    #[error(
        "Cluster node slot or replica endpoint is held by a roster node, a pending admission or a bound node"
    )]
    ClusterNodeConflict = 15004,
    /// The history of cluster changes is full, and none of its entries can be
    /// pruned yet.
    #[error("Cluster operation history is full")]
    ClusterHistoryFull = 15005,
    /// A node cannot join the cluster while replica authentication is off.
    #[error("Joining a cluster requires replica authentication")]
    ClusterJoinRequiresAuth = 15006,
    /// The admission of a node is not in a state that allows the request, for
    /// example it is already bound or ended.
    #[error("Cluster admission refused")]
    ClusterAdmissionRefused = 15007,
    /// The expiry of a node admission is not in the future, or it is further
    /// away than the longest admission time allowed.
    #[error("Cluster admission expiry is outside the allowed TTL window")]
    ClusterInvalidAdmissionExpiry = 15008,
    /// A partition move names the nodes that the partition has now, in the
    /// same member order.
    #[error("Partition move target is the partition's current voter set")]
    ClusterMoveTargetUnchanged = 15009,
    /// The primary node of a partition move is not one of its target nodes.
    #[error("Partition move primary is not one of its target nodes")]
    ClusterMovePrimaryNotInTarget = 15010,
    /// A node that a cluster change needs has no recorded disk: a target of a
    /// partition move, a node of a placement operation, or a voter of a change
    /// of the metadata voters. A move target outside the cluster gets this
    /// refusal too. Recording a disk changes the membership revision, so read
    /// the membership again before a retry.
    #[error("Cluster node has no known storage incarnation")]
    ClusterNodeStorageUnknown = 15011,
    /// The configuration epoch of the partition group, or of the metadata
    /// group, cannot advance, so no change of its voters can start.
    #[error("Partition configuration epoch cannot advance")]
    ClusterConfigurationEpochExhausted = 15012,
    /// A static roster node reported a disk other than the one recorded for
    /// its slot, or an admitted node already holds the slot. The metadata state
    /// machine refuses the transition report of the server node.
    #[error("Static cluster node slot is bound to another disk")]
    ClusterStaticDiskConflict = 15013,
    /// A transition report of a server node contradicts the operation it
    /// names, for example another partition, epoch, disk or member, or another
    /// cut than the recorded one.
    #[error("Cluster transition report contradicts its operation")]
    ClusterTransitionMismatch = 15014,
    /// A transition report of a server node does not fit where the operation
    /// stands, for example it comes before the step it follows, after the
    /// operation ended, or names an older revision of the move.
    #[error("Cluster transition report precedes the step it follows")]
    ClusterTransitionOutOfOrder = 15015,
    /// The coordinator of a placement operation planned a step against a
    /// revision of the operation that is no longer the current one.
    #[error("Cluster placement step was planned against an older operation revision")]
    ClusterPlacementStale = 15030,
    /// A placement operation names a node that is neither in the static
    /// roster nor admitted with its disk bound.
    #[error("Cluster node is not a member of the cluster")]
    ClusterNodeUnknown = 15031,
    /// The metadata state machine refused a step of a placement coordinator,
    /// for example a step that the phase of the operation does not allow, a
    /// move that does not fit the operation, or a move or voter change that
    /// the step starts and the state machine refuses.
    #[error("Cluster placement step breaks a placement rule")]
    ClusterPlacementRefused = 15032,
    /// The spare node of a replacement already stores partition copies.
    #[error("Cluster spare node already stores partition copies")]
    ClusterSpareInUse = 15033,
    /// A cancellation names a placement operation that already completed or
    /// was cancelled.
    #[error("Cluster operation already finished")]
    ClusterOperationFinished = 15034,
    /// The node that a voter removal names is not a voter of the metadata
    /// group.
    #[error("Cluster node is not a voter of the metadata group")]
    ClusterNotMetadataVoter = 15040,
    /// A node that a voter promotion names is not a learner whose admission
    /// bound its disk.
    #[error("Cluster node is not a bound learner of the metadata group")]
    ClusterNotBoundLearner = 15041,
    /// The voter removal would leave the metadata group with no voter.
    #[error("Metadata group cannot lose its last voter")]
    ClusterMetadataGroupTooSmall = 15042,
    /// The primary that a change of the metadata voters names is not one of
    /// the voters after the change.
    #[error("Metadata group primary is not one of its target voters")]
    ClusterMetadataPrimaryNotInTarget = 15043,
    /// The cut of a partition move cannot commit while a target node is not a
    /// voter of the metadata group, because only a metadata voter may vote in
    /// a partition group. The metadata state machine refuses the transition
    /// report of the server node.
    #[error("Partition move target is not yet a voter of the metadata group")]
    ClusterMoveTargetNotMetadataVoter = 15044,
    /// The node that a voter removal names still stores partition copies, or
    /// is a member of a move that still runs.
    #[error("Cluster node still stores partition copies")]
    ClusterNodeHoldsCopies = 15045,
    /// A voter promotion names a node without a pinned replica certificate,
    /// in a deployment that configures voter certificate pins. The metadata
    /// primary refuses the request before it prepares it.
    #[error(
        "Cluster node has no replica certificate pin, which this cluster requires of every voter"
    )]
    ClusterVoterCertificateUnpinned = 15046,
    /// The metadata primary could not freshly confirm the voters that the next
    /// configuration of a change of the metadata voters needs: the larger of
    /// its replication and view-change quorums, its designated primary
    /// included. The metadata primary refuses the request before it prepares
    /// it, and the current voters keep committing. The server log names the
    /// required count and the missing voters, and the members read shows each
    /// node's reachability.
    #[error("Metadata voter change needs a live quorum and primary among its target voters")]
    ClusterMetadataQuorumUnavailable = 15047,
    /// A cancellation names a change of the metadata voters or a partition
    /// move whose cut already committed. The operation continues to its target
    /// configuration and its status shows the committed phase.
    #[error("Cluster operation already committed its cut and continues to its target")]
    ClusterCutCommitted = 15048,
    /// A voter promotion or a placement names a node whose disk a committed
    /// change removed from the metadata group. That disk stays fenced. Release
    /// the admission of its slot and bind a fresh disk there to name the slot
    /// again.
    #[error("Cluster node disk was removed from the metadata group and stays fenced")]
    ClusterMetadataVoterRemoved = 15049,
    /// The node that a voter removal names still claims the root of the object
    /// store, and the claim has not moved to a successor yet.
    #[error("Cluster node claims the store root until the claim moves to a successor")]
    ClusterStoreClaimHeld = 15051,
    /// The node that a voter removal names has objects in the object store
    /// that it has not settled or handed to a successor.
    #[error("Cluster node has store objects that it has not settled or handed to a successor")]
    ClusterStoreObjectsHeld = 15052,
    /// Activation requires authenticated connections between replicas.
    #[error("This operation requires authenticated replica links")]
    ClusterActivationRequiresAuth = 15053,
    /// The requested source level differs from the published cluster level.
    #[error("This operation requires a different active cluster level")]
    ClusterActivationLevelMismatch = 15054,
    /// The operation already authorized barrier dispatch and can no longer be cancelled.
    #[error("Release activation cancellation closed when dispatch was authorized")]
    ClusterActivationCancellationClosed = 15055,
    /// The frozen inventory requires a store root for which no node holds a claim.
    #[error("No node claims the store root required for release activation")]
    ClusterStoreAuthorityUnknown = 15056,
    /// The source granted write authority to the destination cluster.
    #[error("This cluster completed a migration. Connect to the destination cluster")]
    ClusterMigrated = 15057,
    /// An import must open before the destination accepts application traffic.
    #[error("This cluster is closed for import")]
    ClusterImportClosed = 15058,
    /// Producer deduplication state cannot be transferred to another cluster.
    #[error("Migration cannot preserve this cluster's idempotent producer state")]
    ClusterMigrationProducerState = 15059,
    /// Migration attestation does not match the requested operation or challenge.
    #[error("Migration attestation does not match the requested operation or challenge")]
    ClusterAttestationMismatch = 15060,
    /// Export requires supported streams and persisted three-copy topics with at
    /// most 1000 partitions and no message expiry or size limit.
    #[error(
        "Export requires supported streams and persisted three-copy topics with at most 1000 partitions and no message expiry or size limit"
    )]
    ClusterMigrationUnsupportedProfile = 15061,
    /// Import requires an empty destination with no previous migration.
    #[error("Import requires an empty destination with no previous migration")]
    ClusterImportNotEmpty = 15062,
    /// Migration receipt or manifest differs from the frozen inventory.
    #[error("Migration receipt or manifest differs from the frozen inventory")]
    ClusterMigrationReceiptMismatch = 15063,
    /// Import signature does not verify the prepared destination and grant evidence.
    #[error("Import signature does not verify the prepared destination and grant evidence")]
    ClusterImportSignatureInvalid = 15064,
    /// The geo topics of a lost cluster wait for their recovery from the
    /// object store, so the metadata primary admits no placement operation
    /// and no metadata voter change until the recovery ends.
    #[error("The geo topics of a lost cluster wait for their origin recovery")]
    ClusterOriginRecoveryPending = 15065,
}

impl IggyError {
    /// The numeric code of the error, as replies carry it on the wire.
    #[must_use]
    #[expect(
        unsafe_code,
        reason = "reads the u32 discriminant, which #[repr(u32)] places first in every variant"
    )]
    pub const fn as_code(&self) -> u32 {
        // SAFETY: SdkError specifies #[repr(u32)] representation.
        // https://doc.rust-lang.org/reference/items/enumerations.html#pointer-casting
        unsafe { *std::ptr::from_ref::<Self>(self).cast::<u32>() }
    }

    /// The variant name in `snake_case`, for example `invalid_command`.
    #[must_use]
    pub fn as_string(&self) -> &'static str {
        self.into()
    }

    /// The retained operation that an `OperationUncertain`, `LaneBlocked`,
    /// `OperationNotRetained`, `PartitionLaneBlocked` or `FetchProgressUncertain`
    /// error names. A fetch identity supports abandonment only, never replay.
    #[must_use]
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only 5 of about 280 variants name an operation, all others map to None"
    )]
    pub const fn operation_id(&self) -> Option<u64> {
        match self {
            Self::OperationUncertain(operation_id)
            | Self::LaneBlocked(operation_id)
            | Self::OperationNotRetained(operation_id)
            | Self::FetchProgressUncertain(operation_id)
            | Self::PartitionLaneBlocked(_, operation_id) => Some(*operation_id),
            _ => None,
        }
    }

    /// The error for a wire code, with default values in its payload.
    /// [`Self::Error`] for a code that has no variant.
    #[must_use]
    pub fn from_code(code: u32) -> Self {
        Self::from_repr(code).unwrap_or(Self::Error)
    }

    /// The variant name in `snake_case` for a wire code, or `unknown error code`
    /// for a code that has no variant.
    #[must_use]
    pub fn from_code_as_string(code: u32) -> &'static str {
        IggyErrorDiscriminants::from_repr(code)
            .map_or("unknown error code", std::convert::Into::into)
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
        );
    }

    #[test]
    fn gets_string_from_code() {
        assert_eq!(
            IggyError::InvalidConsumerGroupName.as_string(),
            IggyError::from_code_as_string(GROUP_NAME_ERROR_CODE)
        );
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
    fn free_space_reserve_reached_round_trips_by_code() {
        let error = IggyError::FreeSpaceReserveReached;
        assert_eq!(error.as_code(), 4109);
        assert_eq!(IggyError::from_code(4109), error);
        assert_eq!(error.as_string(), "free_space_reserve_reached");
        assert_eq!(IggyError::from_code_as_string(4109), error.as_string());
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
