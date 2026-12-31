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

package iggcon

import "context"

type Client interface {
	// Connect establishes the connection to the server.
	Connect(ctx context.Context) error

	// Close closes the client and releases all the resources.
	Close() error

	// ResolveOperation replays a retained mutation until its final result or ctx deadline.
	// A retained committing poll or fetch returns FetchProgressUncertain without I/O and
	// stays blocked until explicit AbandonOperation. Its ID is not a replay receipt.
	// The client keeps the last outcomes that its replays proved, as many as the operation
	// limit of tcp.WithPendingOperations, also across a session reset. So a later call for
	// the same operation returns that outcome without a request. ierror.OperationNotRetained
	// means that the client never proved the outcome, because a session reset or an abandon
	// came first, or that the proven outcome aged out.
	ResolveOperation(ctx context.Context, operationID uint64) error

	// AbandonOperation forgets local recovery state; it cannot undo a server effect.
	// A ResolveOperation that is still running keeps the lane until it ends, and the
	// client keeps the outcome that it proves.
	AbandonOperation(ctx context.Context, operationID uint64) error

	// GetConnectionInfo returns the current connection information including protocol and server address
	GetConnectionInfo() *ConnectionInfo

	// GetClusterMetadata get the metadata of the cluster including node information, roles, and status.
	// Authentication is required.
	GetClusterMetadata(ctx context.Context) (*ClusterMetadata, error)

	// GetClusterIdentity gets what tells this cluster apart from every other
	// one: its name, its geo origin and its cluster uid. Any node answers,
	// from its configuration and the id of the metadata change log, so the
	// answer of one cluster never differs between its nodes.
	// Authentication is required, and no permission.
	GetClusterIdentity(ctx context.Context) (*ClusterIdentity, error)

	// RetireGeoOrigin retires the geo peer origin, a datacenter that never
	// returns. The cluster then follows nothing of it again: its shadow topics
	// serve what they hold until their retention removes it, and a client may
	// delete them. A datacenter that comes back needs another origin name. An
	// origin that is empty or longer than 255 bytes returns
	// ierror.ErrInvalidFormat without sending.
	// Authentication is required, and root or the permission to manage the servers.
	RetireGeoOrigin(ctx context.Context, origin string) error

	// GetStream get the info about a specific stream by unique ID or name.
	// If the stream does not exist, it returns a nil stream and no error, as
	// the Rust SDK returns None.
	// Authentication is required, and the permission to read the streams.
	GetStream(ctx context.Context, streamId Identifier) (*StreamDetails, error)

	// GetStreams get the info about the streams the caller may read. It reads
	// every page of the list, so the result is not one consistent read. Every page keeps the
	// sign-in and the deadline that the call started with. If the Next of a
	// page is the cursor that its request sent, the call fails with
	// ierror.ErrInvalidFormat.
	// Authentication is required. The list holds the streams the caller may read.
	GetStreams(ctx context.Context) ([]Stream, error)

	// GetStreamsPage get one page of the streams. Send the Next of the page
	// as the Cursor of the next query, with the same other fields, until Next
	// is nil. A query that breaks the page rules is refused with
	// ierror.ErrInvalidCommand before anything is sent.
	// Authentication is required. The page holds the streams the caller may read.
	GetStreamsPage(ctx context.Context, query NamedPageQuery) (*Page[Stream], error)

	// CreateStream create a new stream. Nil options select the defaults.
	// Authentication is required, and the permission to manage the streams.
	//
	// An invalid StreamOptions.EncryptionKey is refused before anything is
	// sent. A valid one travels inside this request, so use TLS on an
	// untrusted network. The server never returns the key: the returned
	// stream reports only its source and fingerprints.
	CreateStream(ctx context.Context, name string, options *StreamOptions) (*StreamDetails, error)

	// UpdateStream patch a stream by unique ID or name: set the keys update
	// names, leave every other key alone.
	// Authentication is required, and the permission to manage the streams.
	UpdateStream(ctx context.Context, streamId Identifier, update StreamUpdate) error

	// DeleteStream delete a stream by unique ID or name.
	// Authentication is required, and the permission to manage the streams.
	DeleteStream(ctx context.Context, id Identifier) error

	// GetTopic Get the info about a specific topic by unique ID or name.
	// If the topic does not exist, it returns a nil topic and no error, as
	// the Rust SDK returns None.
	// Authentication is required, and the permission to read the topics.
	GetTopic(ctx context.Context, streamId, topicId Identifier) (*TopicDetails, error)

	// GetTopics get the info about the topics the caller may read in a
	// stream. It reads every page of the list, so the result is not one
	// consistent read. Every page keeps the sign-in and the deadline that the
	// call started with. If the stream goes missing after the first page, the
	// call fails as GetTopicsPage does for a caller with a global read grant,
	// and ends there for any other caller. If the Next of a page is the cursor
	// that its request sent, the call fails with ierror.ErrInvalidFormat.
	// Authentication is required. The list holds the topics the caller may read.
	GetTopics(ctx context.Context, streamId Identifier) ([]Topic, error)

	// GetTopicsPage get one page of the topics of a stream, as GetStreamsPage
	// does for the streams. If the stream does not exist, or the caller may
	// read no topic of it, a query without a Cursor gets an empty last page.
	// For a caller with a global read grant, a query with a Cursor fails with
	// ierror.ErrStreamIdNotFound, because the stream was deleted during the
	// walk.
	// Authentication is required. The page holds the topics the caller may read.
	GetTopicsPage(ctx context.Context, streamId Identifier, query NamedPageQuery) (*Page[Topic], error)

	// DescribeOptions get the option catalog for a resource scope: every key,
	// with its kind, default and bounds, and whether an update may set or
	// reset it.
	// Authentication is required.
	DescribeOptions(ctx context.Context, scope OptionsScope) ([]OptionSpec, error)

	// GetMetadataChanges get one page of the server's metadata change log: the
	// public results of committed metadata operations after a cursor, or a
	// page of the current state with a current start. Keep the returned Next
	// cursor and send it back to continue. Expired and reset answers mean the
	// mirror rebuilds from current state pages.
	// A query that breaks the request rules is refused with
	// ierror.ErrInvalidCommand before anything is sent.
	// Authentication is required, and the permission to manage the servers.
	GetMetadataChanges(ctx context.Context, query MetadataChangesQuery) (*MetadataChanges, error)

	// Snapshot returns a ZIP archive of the requested server diagnostics.
	// It requires authentication and the global manage_servers permission.
	// A nil or empty snapshotTypes slice requests an empty archive. Pass
	// SystemSnapshotTypeAll alone for all diagnostics except the test section.
	// Snapshot returns ierror.ErrInvalidCommand without sending a request
	// if compression is zero, the list exceeds 255 types, or All appears
	// alongside another type.
	// The call has a 30-second timeout unless ctx has an earlier deadline.
	Snapshot(ctx context.Context, compression SnapshotCompression, snapshotTypes []SystemSnapshotType) ([]byte, error)

	// CreateTopic create a new topic. Nil options select the defaults.
	// Authentication is required, and the permission to manage the topics.
	//
	// TopicOptions.Raw carries keys the server catalog gained after this build
	// shipped. Call DescribeOptions to see which keys a server accepts.
	CreateTopic(
		ctx context.Context,
		streamId Identifier,
		name string,
		options *TopicOptions,
	) (*TopicDetails, error)

	// UpdateTopic patch a topic by unique ID or name: set the keys update
	// names, reset the keys it lists, leave every other key alone.
	// Authentication is required, and the permission to manage the topics.
	//
	// A patch that changes nothing is refused before anything is sent, and so
	// is a patch of typed fields that names a key it may not change. A patch
	// with RawReset names or Options entries is checked by the server, whose
	// catalog may be newer than this build.
	UpdateTopic(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		update TopicUpdate,
	) error

	// DeleteTopic delete a topic by unique ID or name.
	// Authentication is required, and the permission to manage the topics.
	DeleteTopic(ctx context.Context, streamId, topicId Identifier) error

	// SendMessages sends messages using specified partitioning strategy to the given stream and topic by unique IDs or names.
	// Authentication is required, and the permission to send the messages.
	//
	// The returned confirmations report where the server committed the batch.
	// An uncertain mutation returns ierror.OperationUncertain with its exact OperationID.
	// ResolveOperation replays that retained identity; AbandonOperation releases its lane.
	SendMessages(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		partitioning Partitioning,
		messages []IggyMessage,
	) (*SendMessagesResponse, error)

	// PollMessages reads one partition with the limits and the commit policy
	// of options. The server waits up to options.MaxWait for options.MinCount
	// messages and returns at most options.Count messages and options.MaxBytes
	// of records. A first message larger than MaxBytes comes alone in the
	// reply. A Last poll of more than one message whose first message is
	// larger than MaxBytes fails with ierror.ErrInvalidSizeBytes. The call
	// ends after options.RequestTimeout or the deadline of ctx.
	//
	// With CommitOnRead the server stores the offset of the last message it
	// returns as part of the read. When ctx is cancelled, the SDK cancels the
	// poll on the server and waits for its one reply: refused with
	// ierror.ErrTransientNotAccepted when the cancel won and nothing was
	// stored, or with what it read and stored. A reply that the connection
	// loses, or an error reply that does not prove that nothing was stored,
	// ends the call with ierror.FetchProgressUncertain: the server can have
	// stored the offset. The next poll of the partition that stores its
	// offset and every offset store or delete of it then fail with
	// ierror.PartitionLaneBlocked, also after a reconnect, until
	// AbandonOperation. The next Next poll starts after what was stored.
	// CommitAuto is refused with ierror.ErrInvalidConfiguration, because one
	// poll has nothing to count. A partition reader counts and stores it.
	//
	// A continuation of another partition, from PolledMessage.Continuation,
	// is refused with ierror.ErrInvalidCommand. The client holds at most 64
	// deferred polls at once, and a call waits for a free slot within its
	// deadline.
	//
	// Payloads and user headers alias the reply buffer; copy
	// those bytes to retain only the message you need.
	PollMessages(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		partitionId uint32,
		consumer Consumer,
		strategy PollingStrategy,
		options PollOptions,
	) (*PolledMessage, error)

	// StoreConsumerOffset store the consumer offset for a specific consumer or consumer group for the given stream and topic by unique IDs or names.
	// Authentication is required, and the permission to poll the messages.
	// The partition context is read at store time, so a polled offset belongs in StoreConsumerPosition.
	//
	// The context comes from a cached route. After another client deleted and
	// recreated the partition, one call can fail with ErrHistoryUnavailable, or
	// with ErrConsumerGroupPartitionNotOwned for a consumer group. The SDK drops
	// the failed route and does not retry the call. The next call routes again.
	StoreConsumerOffset(
		ctx context.Context,
		consumer Consumer,
		streamId Identifier,
		topicId Identifier,
		offset uint64,
		partitionId *uint32,
	) error

	// StoreConsumerPosition stores a polled position under the partition context of its poll.
	// A store that outlives an incarnation or owner change fails with ErrHistoryUnavailable or
	// ErrConsumerGroupPartitionNotOwned instead of committing into the new incarnation.
	// A zero context takes the context of the route, as in StoreConsumerOffset. Another context that
	// names no incarnation takes the incarnation of the route and keeps its owner and op.
	// Authentication is required, and the permission to poll the messages.
	StoreConsumerPosition(
		ctx context.Context,
		consumer Consumer,
		streamId Identifier,
		topicId Identifier,
		position ConsumerPosition,
	) error

	// GetConsumerOffset get the consumer offset for a specific consumer or consumer group for the given stream and topic by unique IDs or names.
	// Authentication is required, and the permission to poll the messages.
	GetConsumerOffset(
		ctx context.Context,
		consumer Consumer,
		streamId Identifier,
		topicId Identifier,
		partitionId *uint32,
	) (*ConsumerOffsetInfo, error)

	// GetConsumerGroups get the info about all the consumer groups for the given stream and topic by unique IDs or names.
	// It reads every page of the list, so the result is not one consistent read.
	// Every page keeps the sign-in and the deadline that the call started with.
	// If the Next of a page is the cursor that its request sent, the call fails with ierror.ErrInvalidFormat.
	// Authentication is required, and the permission to read the streams or topics.
	GetConsumerGroups(ctx context.Context, streamId Identifier, topicId Identifier) ([]ConsumerGroup, error)

	// GetConsumerGroupsPage get one page of the consumer groups of a topic,
	// as GetStreamsPage does for the streams.
	// Authentication is required, and the permission to read the streams or topics.
	GetConsumerGroupsPage(ctx context.Context, streamId, topicId Identifier, query NamedPageQuery) (*Page[ConsumerGroup], error)

	// DeleteConsumerOffset delete the consumer offset for a specific consumer or consumer group for the given stream and topic by unique IDs or names.
	// Authentication is required, and the permission to poll the messages.
	//
	// The partition context comes from a cached route. After another client
	// deleted and recreated the partition, one call can fail with
	// ErrHistoryUnavailable, or with ErrConsumerGroupPartitionNotOwned for a
	// consumer group. The SDK drops the failed route and does not retry the
	// call. The next call routes again.
	DeleteConsumerOffset(
		ctx context.Context,
		consumer Consumer,
		streamId Identifier,
		topicId Identifier,
		partitionId *uint32,
	) error

	// DeleteConsumerPosition deletes the stored offset of position.PartitionId under the partition
	// context of position. A zero context takes the context of the route. Another context that
	// names no incarnation takes the incarnation of the route and keeps its owner and op.
	DeleteConsumerPosition(ctx context.Context, consumer Consumer, streamId Identifier, topicId Identifier, position ConsumerPosition) error

	// GetConsumerGroup get the info about a specific consumer group by unique ID or name for the given stream and topic by unique IDs or names.
	// If the stream and the topic exist but the group does not, it returns a
	// nil group and no error, as the Rust SDK returns None. A missing stream
	// returns ierror.ErrStreamIdNotFound and a missing topic returns
	// ierror.ErrTopicIdNotFound.
	// Authentication is required, and the permission to read the streams or topics.
	GetConsumerGroup(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		groupId Identifier,
	) (*ConsumerGroupDetails, error)

	// CreateConsumerGroup create a new consumer group for the given stream and topic by unique IDs or names.
	// Authentication is required, and the permission to manage the streams or topics.
	CreateConsumerGroup(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		name string,
	) (*ConsumerGroupDetails, error)

	// DeleteConsumerGroup delete a consumer group by unique ID or name for the given stream and topic by unique IDs or names.
	// Authentication is required, and the permission to manage the streams or topics.
	DeleteConsumerGroup(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		groupId Identifier,
	) error

	// JoinConsumerGroup join a consumer group by unique ID or name for the given stream and topic by unique IDs or names.
	// Authentication is required, and the permission to read the streams or topics.
	JoinConsumerGroup(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		groupId Identifier,
	) error

	// LeaveConsumerGroup leave a consumer group by unique ID or name for the given stream and topic by unique IDs or names.
	// Authentication is required, and the permission to read the streams or topics.
	LeaveConsumerGroup(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		groupId Identifier,
	) error

	// SyncConsumerGroup fetch the partitions this client currently owns in a consumer group,
	// together with the group generation, for the given stream and topic by unique IDs or names.
	// Returns ErrConsumerGroupMemberNotFound when the client is not a member
	// of the group. A member that owns no partition gets a non-nil assignment
	// with an empty Partitions slice.
	// Authentication is required, and the permission to read the streams or topics.
	SyncConsumerGroup(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		groupId Identifier,
	) (*ConsumerGroupAssignment, error)

	// GetPartitionsPage get one page of the partitions of a topic, as
	// GetStreamsPage does for the streams.
	// Authentication is required, and the permission to read the topics.
	GetPartitionsPage(ctx context.Context, streamId, topicId Identifier, query PageQuery) (*Page[PartitionContract], error)

	// CreatePartitions create new N partitions for a topic by unique ID or name.
	// For example, given a topic with 3 partitions, if you create 2 partitions, the topic will have 5 partitions (from 0 to 4).
	// Authentication is required, and the permission to manage the partitions.
	CreatePartitions(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		partitionsCount uint32,
	) error

	// DeletePartitions delete last N partitions for a topic by unique ID or name.
	// For example, given a topic with 5 partitions, if you delete 2 partitions, the topic will have 3 partitions left (from 0 to 2).
	// Authentication is required, and the permission to manage the partitions.
	DeletePartitions(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		partitionsCount uint32,
	) error

	// DeleteSegments deletes N segments from a topic partition by stream and topic unique IDs or names.
	// Authentication is required, and the permission to manage the partitions.
	DeleteSegments(
		ctx context.Context,
		streamId Identifier,
		topicId Identifier,
		partitionId uint32,
		segmentsCount uint32,
	) error

	// GetUser get the info about a specific user by unique ID or username.
	// If the user does not exist, it returns a nil user and no error, as the
	// Rust SDK returns None.
	// Authentication is required, and the permission to read the users, unless the provided user ID is the same as the authenticated user.
	GetUser(ctx context.Context, identifier Identifier) (*UserInfoDetails, error)

	// GetUsers get the info about all the users. It reads every page of the
	// list, so the result is not one consistent read. Every page keeps the
	// sign-in and the deadline that the call started with. If the Next of a
	// page is the cursor that its request sent, the call fails with
	// ierror.ErrInvalidFormat.
	// Authentication is required, and the permission to read the users.
	GetUsers(ctx context.Context) ([]UserInfo, error)

	// GetUsersPage get one page of the users, as GetStreamsPage does for the
	// streams.
	// Authentication is required, and the permission to read the users.
	GetUsersPage(ctx context.Context, query NamedPageQuery) (*Page[UserInfo], error)

	// CreateUser create a new user. Nil options select the defaults.
	// Authentication is required, and the permission to manage the users.
	CreateUser(
		ctx context.Context,
		username string,
		password string,
		status UserStatus,
		permissions *Permissions,
		options *UserOptions,
	) (*UserInfoDetails, error)

	// UpdateUser patch a user by unique ID or username: set the keys update
	// names, leave every other key alone.
	// Authentication is required, and the permission to manage the users.
	UpdateUser(
		ctx context.Context,
		userID Identifier,
		update UserUpdate,
	) error

	// UpdatePermissions update the permissions of a user by unique ID or username.
	// Authentication is required, and the permission to manage the users.
	UpdatePermissions(ctx context.Context, userID Identifier, permissions *Permissions) error

	// ChangePassword change the password of a user by unique ID or username.
	// Authentication is required, and the permission to manage the users, unless the provided user ID is the same as the authenticated user.
	ChangePassword(
		ctx context.Context,
		userID Identifier,
		currentPassword string,
		newPassword string,
	) error

	// DeleteUser delete a user by unique ID or username.
	// Authentication is required, and the permission to manage the users.
	DeleteUser(ctx context.Context, identifier Identifier) error

	// CreatePersonalAccessToken create a new personal access token for the currently authenticated user.
	// The expiry is the token lifetime in microseconds. IggyExpiryServerDefault and IggyExpiryNeverExpire create a token that never expires.
	CreatePersonalAccessToken(ctx context.Context, name string, expiry Duration) (*RawPersonalAccessToken, error)

	// DeletePersonalAccessToken delete a personal access token of the currently authenticated user by unique token name.
	DeletePersonalAccessToken(ctx context.Context, name string) error

	// GetPersonalAccessTokens get the info about all the personal access tokens of the currently authenticated user.
	GetPersonalAccessTokens(ctx context.Context) ([]PersonalAccessTokenInfo, error)

	// LoginWithPersonalAccessToken logs in the user with the provided personal
	// access token. When a session is already bound, the client attempts to
	// log out the previous session within a bounded timeout before signing in;
	// if no node answers within that cap, the old session can linger until its
	// lease expires.
	LoginWithPersonalAccessToken(ctx context.Context, token string) (*IdentityInfo, error)

	// LoginUser logs in a user by username and password. When a session is
	// already bound, the client attempts to log out the previous session
	// within a bounded timeout before signing in; if no node answers within
	// that cap, the old session can linger until its lease expires.
	LoginUser(ctx context.Context, username string, password string) (*IdentityInfo, error)

	// LogoutUser logs out the currently authenticated user. It signs the
	// client out locally on success, on a committed server outcome, on an
	// uncertain outcome (OperationUncertain), or when stopping an in-progress
	// automatic recovery on an already-unbound session. Pre-admission and
	// uncommitted refusals (such as ErrTransientNotAccepted, ErrLifecycleBusy,
	// ErrFreeSpaceReserveReached, ErrNotConnected, ErrClientShutdown,
	// ErrPendingOperationsFull, ErrPendingOperationTooLarge, LaneBlocked,
	// context.Canceled, or context.DeadlineExceeded) preserve the sign-in and
	// any automatic recovery.
	LogoutUser(ctx context.Context) error

	// GetStats get the stats of the system such as PID, memory usage, streams count etc.
	// Authentication is required, and the permission to read the server info.
	GetStats(ctx context.Context) (*Stats, error)

	// Ping the server to check if it's alive.
	Ping(ctx context.Context) error

	// GetClients get the info about all the currently connected clients (not to be confused with the users).
	// Authentication is required, and the permission to read the server info.
	GetClients(ctx context.Context) ([]ClientInfo, error)

	// GetClient get the info about a specific client by unique ID (not to be confused with the user).
	// If the client does not exist, it returns a nil client and no error, as
	// the Rust SDK returns None.
	// Authentication is required, and the permission to read the server info.
	GetClient(ctx context.Context, clientId uint32) (*ClientInfoDetails, error)

	// GetMe get the info about the client that is currently connected (not to be confused with the user).
	// Authentication is required.
	GetMe(ctx context.Context) (*ClientInfoDetails, error)

	// SendBinaryRequest sends a command code and payload and returns the raw response body.
	// Session-control codes return ierror.ErrInvalidCommand without writing to the connection.
	// Message sends, polls and consumer offset writes are stamped with the partition context
	// their typed methods would capture, and keep it across retries. A send must name an
	// explicit partition id: a balanced or key-partitioned send returns
	// ierror.ErrFeatureUnavailable without writing, so use SendMessages for those.
	SendBinaryRequest(ctx context.Context, code uint32, payload []byte) ([]byte, error)

	// SendBinaryRequestToReplica sends a command code and payload to the replica with id
	// replicaID, for example to read the stats that replica keeps for itself, and returns
	// that replica's raw response body. Replica ids are the ones GetClusterMetadata returns.
	// The request carries the session's metadata watermark, so the replica answers once it
	// applied the metadata the session saw. Session-control codes, replicated commands,
	// polls and consumer offset reads return ierror.ErrInvalidCommand without writing to
	// the connection. An id the roster does not name returns ierror.ErrInvalidIdentifier.
	// The replica's own refusal, such as ierror.ErrNotPrimary, is returned and never
	// retried on another replica.
	SendBinaryRequestToReplica(ctx context.Context, code uint32, payload []byte, replicaID uint8) ([]byte, error)
}

// ClusterClient manages cluster membership and placement on a supported transport.
// Read the membership revision with GetClusterMembersPage. For each new mutation,
// ExpectedRevision must match that revision. Retry a request with the same
// RequestID, arguments and ExpectedRevision to recover the original operation.
type ClusterClient interface {
	// GetClusterMembersPage reads a page of nodes and the cluster membership revision.
	GetClusterMembersPage(ctx context.Context, query PageQuery) (*ClusterMembers, error)
	// GetClusterOperation reads the selected operation and one page of partition progress.
	GetClusterOperation(ctx context.Context, selector ClusterOperationSelector, query PageQuery) (*ClusterOperation, error)
	// AdmitClusterNode reserves a learner slot for a joining node.
	AdmitClusterNode(ctx context.Context, request AdmitClusterNode) (*ClusterMutation, error)
	// CancelClusterOperation requests cancellation of an operation that still allows it.
	CancelClusterOperation(ctx context.Context, request CancelClusterOperation) (*ClusterMutation, error)
	// MoveClusterPartition moves a partition to the specified replicas and primary.
	MoveClusterPartition(ctx context.Context, request MoveClusterPartition) (*ClusterMutation, error)
	// EvacuateClusterNode moves copies off a node before removing it.
	EvacuateClusterNode(ctx context.Context, request EvacuateClusterNode) (*ClusterMutation, error)
	// RedistributeClusterNodes balances partition copies across the selected nodes.
	RedistributeClusterNodes(ctx context.Context, request RedistributeClusterNodes) (*ClusterMutation, error)
	// ReplaceClusterNode moves a node's copies to a spare before removal.
	ReplaceClusterNode(ctx context.Context, request ReplaceClusterNode) (*ClusterMutation, error)
	// MaintainClusterNode opens a maintenance window so the caller can assess whether the node may stop.
	MaintainClusterNode(ctx context.Context, request MaintainClusterNode) (*ClusterMutation, error)
	// PromoteMetadataVoters adds bound learners to the metadata voter set.
	PromoteMetadataVoters(ctx context.Context, request PromoteMetadataVoters) (*ClusterMutation, error)
	// RemoveMetadataVoter removes a node from the metadata voter set.
	RemoveMetadataVoter(ctx context.Context, request RemoveMetadataVoter) (*ClusterMutation, error)
	// ActivateRelease requests activation of a new release level.
	ActivateRelease(ctx context.Context, request ActivateRelease) (*ClusterMutation, error)
}
