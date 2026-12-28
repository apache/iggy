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

package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/apache/iggy/foreign/go/client/reader"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
)

// defaultResolveDeadline is the budget of a resolution that names none.
const defaultResolveDeadline = 30 * time.Second

type noArgs struct{}

type loginArgs struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type streamArgs struct {
	StreamID id `json:"stream_id"`
}

type createStreamArgs struct {
	Name             string  `json:"name"`
	EncryptionKeyHex *string `json:"encryption_key_hex"`
}

type updateStreamArgs struct {
	StreamID id       `json:"stream_id"`
	Name     *string  `json:"name"`
	Reset    []string `json:"reset"`
}

type topicArgs struct {
	StreamID id `json:"stream_id"`
	TopicID  id `json:"topic_id"`
}

type topicsPageArgs struct {
	namedPageArgs
	StreamID id `json:"stream_id"`
}

type createTopicArgs struct {
	StreamID        id         `json:"stream_id"`
	Name            string     `json:"name"`
	PartitionsCount *uint32    `json:"partitions_count"`
	MessageExpiry   *expiry    `json:"message_expiry"`
	MaxTopicSize    *topicSize `json:"max_topic_size"`
}

type updateTopicArgs struct {
	StreamID      id         `json:"stream_id"`
	TopicID       id         `json:"topic_id"`
	Name          *string    `json:"name"`
	MessageExpiry *expiry    `json:"message_expiry"`
	MaxTopicSize  *topicSize `json:"max_topic_size"`
	Reset         []string   `json:"reset"`
}

type partitionsArgs struct {
	StreamID        id     `json:"stream_id"`
	TopicID         id     `json:"topic_id"`
	PartitionsCount uint32 `json:"partitions_count"`
}

type deleteSegmentsArgs struct {
	StreamID      id     `json:"stream_id"`
	TopicID       id     `json:"topic_id"`
	PartitionID   uint32 `json:"partition_id"`
	SegmentsCount uint32 `json:"segments_count"`
}

type partitionsPageArgs struct {
	pageArgs
	StreamID id `json:"stream_id"`
	TopicID  id `json:"topic_id"`
}

type sendArgs struct {
	StreamID     id           `json:"stream_id"`
	TopicID      id           `json:"topic_id"`
	Partitioning partitioning `json:"partitioning"`
	Messages     []messageArg `json:"messages"`
}

type pollArgs struct {
	StreamID    id        `json:"stream_id"`
	TopicID     id        `json:"topic_id"`
	PartitionID uint32    `json:"partition_id"`
	Consumer    *consumer `json:"consumer"`
	Strategy    strategy  `json:"strategy"`
	Count       uint32    `json:"count"`
	Commit      string    `json:"commit"`
	MaxWaitMs   *wireU64  `json:"max_wait_ms"`
	MinCount    *uint32   `json:"min_count"`
}

type createGroupArgs struct {
	StreamID id     `json:"stream_id"`
	TopicID  id     `json:"topic_id"`
	Name     string `json:"name"`
}

type groupArgs struct {
	StreamID id `json:"stream_id"`
	TopicID  id `json:"topic_id"`
	GroupID  id `json:"group_id"`
}

type groupsPageArgs struct {
	namedPageArgs
	StreamID id `json:"stream_id"`
	TopicID  id `json:"topic_id"`
}

type offsetArgs struct {
	Consumer    consumer `json:"consumer"`
	StreamID    id       `json:"stream_id"`
	TopicID     id       `json:"topic_id"`
	PartitionID uint32   `json:"partition_id"`
}

type storeOffsetArgs struct {
	Consumer    consumer `json:"consumer"`
	StreamID    id       `json:"stream_id"`
	TopicID     id       `json:"topic_id"`
	PartitionID uint32   `json:"partition_id"`
	Offset      wireU64  `json:"offset"`
}

type positionArgs struct {
	Consumer   consumer      `json:"consumer"`
	StreamID   id            `json:"stream_id"`
	TopicID    id            `json:"topic_id"`
	Checkpoint checkpointArg `json:"checkpoint"`
}

type buildReaderArgs struct {
	StreamID   id        `json:"stream_id"`
	TopicID    id        `json:"topic_id"`
	Consumer   *consumer `json:"consumer"`
	Partitions []uint32  `json:"partitions"`
	Start      *strategy `json:"start"`
	MaxWaitMs  *wireU64  `json:"max_wait_ms"`
	Commit     string    `json:"commit"`
}

type buildConsumerArgs struct {
	StreamID  id       `json:"stream_id"`
	TopicID   id       `json:"topic_id"`
	Group     string   `json:"group"`
	MaxWaitMs *wireU64 `json:"max_wait_ms"`
	Count     *uint32  `json:"count"`
	Commit    string   `json:"commit"`
}

type binaryRequestArgs struct {
	Code       uint32 `json:"code"`
	PayloadHex string `json:"payload_hex"`
}

type binaryRequestToReplicaArgs struct {
	Code       uint32 `json:"code"`
	PayloadHex string `json:"payload_hex"`
	Replica    uint8  `json:"replica"`
}

type describeOptionsArgs struct {
	Scope string `json:"scope"`
}

type clientArgs struct {
	ClientID uint32 `json:"client_id"`
}

type snapshotArgs struct {
	Compression   string   `json:"compression"`
	SnapshotTypes []string `json:"snapshot_types"`
}

type globalPermissionsArg struct {
	ManageServers bool `json:"manage_servers"`
	ReadServers   bool `json:"read_servers"`
	ManageUsers   bool `json:"manage_users"`
	ReadUsers     bool `json:"read_users"`
	ManageStreams bool `json:"manage_streams"`
	ReadStreams   bool `json:"read_streams"`
	ManageTopics  bool `json:"manage_topics"`
	ReadTopics    bool `json:"read_topics"`
	PollMessages  bool `json:"poll_messages"`
	SendMessages  bool `json:"send_messages"`
}

type permissionsArg struct {
	Global globalPermissionsArg `json:"global"`
}

type createUserArgs struct {
	Username    string          `json:"username"`
	Password    string          `json:"password"`
	Status      *string         `json:"status"`
	Permissions *permissionsArg `json:"permissions"`
}

type userArgs struct {
	UserID id `json:"user_id"`
}

type updateUserArgs struct {
	UserID   id      `json:"user_id"`
	Username *string `json:"username"`
	Status   *string `json:"status"`
}

type updatePermissionsArgs struct {
	UserID      id              `json:"user_id"`
	Permissions *permissionsArg `json:"permissions"`
}

type changePasswordArgs struct {
	UserID          id     `json:"user_id"`
	CurrentPassword string `json:"current_password"`
	NewPassword     string `json:"new_password"`
}

type createTokenArgs struct {
	Name   string `json:"name"`
	Expiry expiry `json:"expiry"`
}

type tokenArgs struct {
	Name string `json:"name"`
}

type loginWithTokenArgs struct {
	Token string `json:"token"`
}

type metadataChangesArgs struct {
	Start  metadataStart `json:"start"`
	Groups []string      `json:"groups"`
	Limit  *uint32       `json:"limit"`
}

type resolveArgs struct {
	OperationID wireU64  `json:"operation_id"`
	DeadlineMs  *wireU64 `json:"deadline_ms"`
}

type abandonArgs struct {
	OperationID wireU64 `json:"operation_id"`
}

type retireGeoOriginArgs struct {
	Origin string `json:"origin"`
}

// disconnecter is the SDK client that can drop its links and connect again.
type disconnecter interface{ Disconnect() error }

// disconnectable is the client, or the client that it wraps, as a
// disconnecter, or nil.
func disconnectable(client iggcon.Client) disconnecter {
	for {
		if dropping, ok := client.(disconnecter); ok {
			return dropping
		}
		wrapper, ok := client.(interface{ Unwrap() iggcon.Client })
		if !ok {
			return nil
		}
		client = wrapper.Unwrap()
	}
}

func (a *agent) call(ctx context.Context, entity, method string, raw json.RawMessage, saveAs string) (answer reply) {
	defer answerSDKPanic(&answer)
	if method == "next" {
		if err := decode(raw, &noArgs{}); err != nil {
			return argumentError(err)
		}
		return a.next(ctx, entity)
	}
	// A call that a cancel or a reset ended before this lookup answers as
	// the SDK answers a call whose context ended.
	cli, err := a.client(ctx, entity)
	if err != nil {
		return sdkError(err)
	}
	if cli == nil {
		return failure("no client %q", entity)
	}
	switch method {
	case "connect":
		return noArgsCall(raw, func() error { return cli.Connect(ctx) })
	case "disconnect":
		dropping := disconnectable(cli)
		if dropping == nil {
			return unsupported("a client without Disconnect")
		}
		return noArgsCall(raw, dropping.Disconnect)
	case "ping":
		return noArgsCall(raw, func() error { return cli.Ping(ctx) })
	case "logout_user":
		return noArgsCall(raw, func() error { return cli.LogoutUser(ctx) })
	case "login_user":
		var args loginArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		identity, err := cli.LoginUser(ctx, args.Username, args.Password)
		if err != nil {
			return sdkError(err)
		}
		return result(identityResult{UserID: identity.UserId})
	case "get_stream":
		var args streamArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		stream, err := cli.GetStream(ctx, args.StreamID.identifier)
		if err != nil {
			return sdkError(err)
		}
		if stream == nil {
			return result(nil)
		}
		return converted(canonicalStreamDetails(stream))
	case "get_streams":
		if err := decode(raw, &noArgs{}); err != nil {
			return argumentError(err)
		}
		streams, err := cli.GetStreams(ctx)
		if err != nil {
			return sdkError(err)
		}
		results := make([]streamResult, 0, len(streams))
		for _, stream := range streams {
			converted, err := canonicalStream(stream)
			if err != nil {
				return failure("result: %v", err)
			}
			results = append(results, converted)
		}
		return result(results)
	case "get_streams_page":
		var args namedPageArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		query, err := args.namedQuery()
		if err != nil {
			return argumentError(err)
		}
		page, err := cli.GetStreamsPage(ctx, query)
		if err != nil {
			return sdkError(err)
		}
		return converted(canonicalPage(page, canonicalStream))
	case "create_stream":
		var args createStreamArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		var options *iggcon.StreamOptions
		if args.EncryptionKeyHex != nil {
			key, err := hex.DecodeString(*args.EncryptionKeyHex)
			if err != nil {
				return failure("encryption_key_hex: %v", err)
			}
			options = &iggcon.StreamOptions{EncryptionKey: key}
		}
		stream, err := cli.CreateStream(ctx, args.Name, options)
		if err != nil {
			return sdkError(err)
		}
		return converted(canonicalStreamDetails(stream))
	case "update_stream":
		var args updateStreamArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		update := iggcon.StreamUpdate{Name: args.Name, RawReset: args.Reset}
		return nullOrError(cli.UpdateStream(ctx, args.StreamID.identifier, update))
	case "delete_stream":
		var args streamArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.DeleteStream(ctx, args.StreamID.identifier))
	case "get_topic":
		var args topicArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		topic, err := cli.GetTopic(ctx, args.StreamID.identifier, args.TopicID.identifier)
		if err != nil {
			return sdkError(err)
		}
		if topic == nil {
			return result(nil)
		}
		return converted(canonicalTopicDetails(topic))
	case "get_topics":
		var args streamArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		topics, err := cli.GetTopics(ctx, args.StreamID.identifier)
		if err != nil {
			return sdkError(err)
		}
		results := make([]topicResult, 0, len(topics))
		for _, topic := range topics {
			converted, err := canonicalTopic(topic)
			if err != nil {
				return failure("result: %v", err)
			}
			results = append(results, converted)
		}
		return result(results)
	case "get_topics_page":
		var args topicsPageArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		query, err := args.namedQuery()
		if err != nil {
			return argumentError(err)
		}
		page, err := cli.GetTopicsPage(ctx, args.StreamID.identifier, query)
		if err != nil {
			return sdkError(err)
		}
		return converted(canonicalPage(page, canonicalTopic))
	case "create_topic":
		var args createTopicArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		options := &iggcon.TopicOptions{PartitionsCount: args.PartitionsCount}
		if args.MessageExpiry != nil {
			options.MessageExpiry = &args.MessageExpiry.value
		}
		if args.MaxTopicSize != nil {
			options.MaxTopicSize = &args.MaxTopicSize.value
		}
		topic, err := cli.CreateTopic(ctx, args.StreamID.identifier, args.Name, options)
		if err != nil {
			return sdkError(err)
		}
		return converted(canonicalTopicDetails(topic))
	case "update_topic":
		var args updateTopicArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		update := iggcon.TopicUpdate{Name: args.Name, RawReset: args.Reset}
		if args.MessageExpiry != nil {
			update.MessageExpiry = &args.MessageExpiry.value
		}
		if args.MaxTopicSize != nil {
			update.MaxTopicSize = &args.MaxTopicSize.value
		}
		return nullOrError(cli.UpdateTopic(ctx, args.StreamID.identifier, args.TopicID.identifier, update))
	case "delete_topic":
		var args topicArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.DeleteTopic(ctx, args.StreamID.identifier, args.TopicID.identifier))
	case "create_partitions":
		var args partitionsArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.CreatePartitions(ctx, args.StreamID.identifier, args.TopicID.identifier, args.PartitionsCount))
	case "delete_partitions":
		var args partitionsArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.DeletePartitions(ctx, args.StreamID.identifier, args.TopicID.identifier, args.PartitionsCount))
	case "delete_segments":
		var args deleteSegmentsArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.DeleteSegments(ctx, args.StreamID.identifier, args.TopicID.identifier,
			args.PartitionID, args.SegmentsCount))
	case "get_partitions_page":
		var args partitionsPageArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		query, err := args.query()
		if err != nil {
			return argumentError(err)
		}
		page, err := cli.GetPartitionsPage(ctx, args.StreamID.identifier, args.TopicID.identifier, query)
		if err != nil {
			return sdkError(err)
		}
		return converted(canonicalPage(page, infallible(canonicalPartition)))
	case "send_messages":
		var args sendArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		messages := make([]iggcon.IggyMessage, 0, len(args.Messages))
		for _, message := range args.Messages {
			built, err := message.message()
			if err != nil {
				return argumentError(err)
			}
			messages = append(messages, built)
		}
		partitioning, err := args.Partitioning.sdkValue()
		if err != nil {
			return sdkError(err)
		}
		_, err = cli.SendMessages(ctx, args.StreamID.identifier, args.TopicID.identifier, partitioning, messages)
		return nullOrError(err)
	case "poll_messages":
		var args pollArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		maxWait, err := milliseconds(args.MaxWaitMs)
		if err != nil {
			return unsupported("max_wait_ms: %v", err)
		}
		options := iggcon.DefaultPollOptions()
		options.Count = args.Count
		options.MaxWait = maxWait
		if args.MinCount != nil {
			options.MinCount = *args.MinCount
		}
		commit, err := commitPolicy(args.Commit)
		if err != nil {
			return argumentError(err)
		}
		options.Commit = commit
		polled, err := cli.PollMessages(ctx, args.StreamID.identifier, args.TopicID.identifier,
			args.PartitionID, consumerOrDefault(args.Consumer), args.Strategy.value, options)
		if err != nil {
			return sdkError(err)
		}
		if err := ctx.Err(); err != nil {
			return cancelled(err)
		}
		answer := converted(canonicalPolled(polled))
		answer.polled = &polledBatch{entity: entity, client: cli, batch: polled}
		return answer
	case "create_consumer_group":
		var args createGroupArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		group, err := cli.CreateConsumerGroup(ctx, args.StreamID.identifier, args.TopicID.identifier, args.Name)
		if err != nil {
			return sdkError(err)
		}
		return result(canonicalGroup(group))
	case "get_consumer_group":
		var args groupArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		group, err := cli.GetConsumerGroup(ctx, args.StreamID.identifier, args.TopicID.identifier, args.GroupID.identifier)
		if err != nil {
			return sdkError(err)
		}
		if group == nil {
			return result(nil)
		}
		return result(canonicalGroup(group))
	case "delete_consumer_group":
		var args groupArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.DeleteConsumerGroup(ctx, args.StreamID.identifier, args.TopicID.identifier, args.GroupID.identifier))
	case "get_consumer_groups":
		var args topicArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		groups, err := cli.GetConsumerGroups(ctx, args.StreamID.identifier, args.TopicID.identifier)
		if err != nil {
			return sdkError(err)
		}
		results := make([]consumerGroupSummaryResult, 0, len(groups))
		for _, group := range groups {
			results = append(results, canonicalGroupSummary(group))
		}
		return result(results)
	case "get_consumer_groups_page":
		var args groupsPageArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		query, err := args.namedQuery()
		if err != nil {
			return argumentError(err)
		}
		page, err := cli.GetConsumerGroupsPage(ctx, args.StreamID.identifier, args.TopicID.identifier, query)
		if err != nil {
			return sdkError(err)
		}
		return converted(canonicalPage(page, infallible(canonicalGroupSummary)))
	case "join_consumer_group":
		var args groupArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.JoinConsumerGroup(ctx, args.StreamID.identifier, args.TopicID.identifier, args.GroupID.identifier))
	case "leave_consumer_group":
		var args groupArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.LeaveConsumerGroup(ctx, args.StreamID.identifier, args.TopicID.identifier, args.GroupID.identifier))
	case "store_consumer_offset":
		var args storeOffsetArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.StoreConsumerOffset(ctx, args.Consumer.value, args.StreamID.identifier,
			args.TopicID.identifier, uint64(args.Offset), &args.PartitionID))
	case "get_consumer_offset":
		var args offsetArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		offset, err := cli.GetConsumerOffset(ctx, args.Consumer.value, args.StreamID.identifier,
			args.TopicID.identifier, &args.PartitionID)
		if err != nil {
			return sdkError(err)
		}
		if offset == nil {
			return result(nil)
		}
		return result(canonicalOffset(offset))
	case "delete_consumer_offset":
		var args offsetArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.DeleteConsumerOffset(ctx, args.Consumer.value, args.StreamID.identifier,
			args.TopicID.identifier, &args.PartitionID))
	case "store_consumer_position":
		return a.positionCall(ctx, entity, raw, cli.StoreConsumerPosition)
	case "delete_consumer_position":
		return a.positionCall(ctx, entity, raw, cli.DeleteConsumerPosition)
	case "build_reader":
		var args buildReaderArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		if saveAs == "" {
			return failure("build_reader needs save_as")
		}
		commit, err := commitPolicy(args.Commit)
		if err != nil {
			return argumentError(err)
		}
		maxWait, err := milliseconds(args.MaxWaitMs)
		if err != nil {
			return unsupported("max_wait_ms: %v", err)
		}
		options := iggcon.DefaultPollOptions()
		options.Commit = commit
		options.MaxWait = maxWait
		readerOptions := []reader.Option{reader.WithPollOptions(options)}
		if args.Partitions != nil {
			readerOptions = append(readerOptions, reader.WithPartitions(args.Partitions...))
		}
		if args.Start != nil {
			readerOptions = append(readerOptions, reader.WithStart(args.Start.value))
		}
		built, err := reader.NewPartitionReader(ctx, cli, args.StreamID.identifier, args.TopicID.identifier,
			consumerOrDefault(args.Consumer), readerOptions...)
		if err != nil {
			return sdkError(err)
		}
		return a.keep(ctx, func() { a.readers[saveAs] = &readerEntity{turns: newReadTurns(), reader: built} },
			func() error { return built.Close(context.Background()) })
	case "build_consumer":
		var args buildConsumerArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		if saveAs == "" {
			return failure("build_consumer needs save_as")
		}
		commit, err := commitPolicy(args.Commit)
		if err != nil {
			return argumentError(err)
		}
		maxWait, err := milliseconds(args.MaxWaitMs)
		if err != nil {
			return unsupported("max_wait_ms: %v", err)
		}
		options := iggcon.DefaultPollOptions()
		options.Commit = commit
		options.MaxWait = maxWait
		if args.Count != nil {
			options.Count = *args.Count
		}
		group, err := iggcon.NewIdentifier(args.Group)
		if err != nil {
			return sdkError(err)
		}
		built, err := reader.NewIggyConsumer(ctx, cli, args.StreamID.identifier, args.TopicID.identifier,
			iggcon.NewGroupConsumer(group), reader.WithPollOptions(options))
		if err != nil {
			return sdkError(err)
		}
		return a.keep(ctx, func() { a.consumers[saveAs] = &consumerEntity{turns: newReadTurns(), consumer: built} },
			func() error { return built.Shutdown(context.Background()) })
	case "send_binary_request":
		var args binaryRequestArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		payload, err := hex.DecodeString(args.PayloadHex)
		if err != nil {
			return failure("payload_hex: %v", err)
		}
		answer, err := cli.SendBinaryRequest(ctx, args.Code, payload)
		if err != nil {
			return sdkError(err)
		}
		return result(rawResult{PayloadHex: hex.EncodeToString(answer)})
	case "send_binary_request_to_replica":
		var args binaryRequestToReplicaArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		payload, err := hex.DecodeString(args.PayloadHex)
		if err != nil {
			return failure("payload_hex: %v", err)
		}
		answer, err := cli.SendBinaryRequestToReplica(ctx, args.Code, payload, args.Replica)
		if err != nil {
			return sdkError(err)
		}
		return result(rawResult{PayloadHex: hex.EncodeToString(answer)})
	case "describe_options":
		var args describeOptionsArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		scopes := map[string]iggcon.OptionsScope{
			"stream": iggcon.OptionsScopeStream, "topic": iggcon.OptionsScopeTopic, "user": iggcon.OptionsScopeUser,
		}
		scope, known := scopes[args.Scope]
		if !known {
			return failure("unknown scope %q", args.Scope)
		}
		specs, err := cli.DescribeOptions(ctx, scope)
		if err != nil {
			return sdkError(err)
		}
		results := make([]optionSpecResult, 0, len(specs))
		for _, spec := range specs {
			results = append(results, canonicalOptionSpec(spec))
		}
		return result(results)
	case "get_me":
		if err := decode(raw, &noArgs{}); err != nil {
			return argumentError(err)
		}
		me, err := cli.GetMe(ctx)
		if err != nil {
			return sdkError(err)
		}
		return result(canonicalClientDetails(me))
	case "get_client":
		var args clientArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		found, err := cli.GetClient(ctx, args.ClientID)
		if err != nil {
			return sdkError(err)
		}
		if found == nil {
			return result(nil)
		}
		return result(canonicalClientDetails(found))
	case "get_clients":
		if err := decode(raw, &noArgs{}); err != nil {
			return argumentError(err)
		}
		clients, err := cli.GetClients(ctx)
		if err != nil {
			return sdkError(err)
		}
		results := make([]clientInfoResult, 0, len(clients))
		for _, client := range clients {
			results = append(results, canonicalClient(client))
		}
		return result(results)
	case "get_stats":
		if err := decode(raw, &noArgs{}); err != nil {
			return argumentError(err)
		}
		stats, err := cli.GetStats(ctx)
		if err != nil {
			return sdkError(err)
		}
		return result(canonicalStats(stats))
	case "snapshot":
		var args snapshotArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		compression, err := snapshotCompression(args.Compression)
		if err != nil {
			return argumentError(err)
		}
		types := make([]iggcon.SystemSnapshotType, 0, len(args.SnapshotTypes))
		for _, name := range args.SnapshotTypes {
			kind, err := snapshotType(name)
			if err != nil {
				return argumentError(err)
			}
			types = append(types, kind)
		}
		archive, err := cli.Snapshot(ctx, compression, types)
		if err != nil {
			return sdkError(err)
		}
		return result(rawResult{PayloadHex: hex.EncodeToString(archive)})
	case "create_user":
		var args createUserArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		status, err := userStatus(args.Status)
		if err != nil {
			return argumentError(err)
		}
		user, err := cli.CreateUser(ctx, args.Username, args.Password, status, sdkPermissions(args.Permissions), nil)
		if err != nil {
			return sdkError(err)
		}
		return converted(canonicalUser(user))
	case "get_user":
		var args userArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		user, err := cli.GetUser(ctx, args.UserID.identifier)
		if err != nil {
			return sdkError(err)
		}
		if user == nil {
			return result(nil)
		}
		return converted(canonicalUser(user))
	case "update_user":
		var args updateUserArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		update := iggcon.UserUpdate{Username: args.Username}
		if args.Status != nil {
			status, err := userStatus(args.Status)
			if err != nil {
				return argumentError(err)
			}
			update.Status = &status
		}
		return nullOrError(cli.UpdateUser(ctx, args.UserID.identifier, update))
	case "delete_user":
		var args userArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.DeleteUser(ctx, args.UserID.identifier))
	case "get_users":
		if err := decode(raw, &noArgs{}); err != nil {
			return argumentError(err)
		}
		users, err := cli.GetUsers(ctx)
		if err != nil {
			return sdkError(err)
		}
		results := make([]userResult, 0, len(users))
		for _, user := range users {
			converted, err := canonicalUserInfo(user)
			if err != nil {
				return failure("result: %v", err)
			}
			results = append(results, converted)
		}
		return result(results)
	case "get_users_page":
		var args namedPageArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		query, err := args.namedQuery()
		if err != nil {
			return argumentError(err)
		}
		page, err := cli.GetUsersPage(ctx, query)
		if err != nil {
			return sdkError(err)
		}
		return converted(canonicalPage(page, canonicalUserInfo))
	case "update_permissions":
		var args updatePermissionsArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.UpdatePermissions(ctx, args.UserID.identifier, sdkPermissions(args.Permissions)))
	case "change_password":
		var args changePasswordArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.ChangePassword(ctx, args.UserID.identifier, args.CurrentPassword, args.NewPassword))
	case "get_personal_access_tokens":
		if err := decode(raw, &noArgs{}); err != nil {
			return argumentError(err)
		}
		tokens, err := cli.GetPersonalAccessTokens(ctx)
		if err != nil {
			return sdkError(err)
		}
		results := make([]personalAccessTokenResult, 0, len(tokens))
		for _, token := range tokens {
			results = append(results, canonicalToken(token))
		}
		return result(results)
	case "create_personal_access_token":
		var args createTokenArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		token, err := cli.CreatePersonalAccessToken(ctx, args.Name, args.Expiry.value)
		if err != nil {
			return sdkError(err)
		}
		return result(rawPersonalAccessTokenResult{Token: token.Token})
	case "delete_personal_access_token":
		var args tokenArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.DeletePersonalAccessToken(ctx, args.Name))
	case "login_with_personal_access_token":
		var args loginWithTokenArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		identity, err := cli.LoginWithPersonalAccessToken(ctx, args.Token)
		if err != nil {
			return sdkError(err)
		}
		return result(identityResult{UserID: identity.UserId})
	case "get_metadata_changes":
		var args metadataChangesArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		groups := make([]iggcon.MetadataChangeGroup, 0, len(args.Groups))
		for _, name := range args.Groups {
			group, err := iggcon.ParseMetadataChangeGroup(name)
			if err != nil {
				return argumentError(err)
			}
			groups = append(groups, group)
		}
		query := iggcon.NewMetadataChangesQuery(args.Start.value, groups...)
		if args.Limit != nil {
			query.Limit = *args.Limit
		}
		changes, err := cli.GetMetadataChanges(ctx, query)
		if err != nil {
			return sdkError(err)
		}
		return converted(changesView(changes))
	case "get_connection_info":
		if err := decode(raw, &noArgs{}); err != nil {
			return argumentError(err)
		}
		info := cli.GetConnectionInfo()
		return result(connectionInfoResult{ServerAddress: info.ServerAddress})
	case "get_cluster_identity", "get_cluster_members_page", "get_cluster_operation",
		"admit_cluster_node",
		"cancel_cluster_operation",
		"move_cluster_partition",
		"evacuate_cluster_node",
		"redistribute_cluster_nodes",
		"replace_cluster_node",
		"maintain_cluster_node",
		"promote_metadata_voters",
		"remove_metadata_voter",
		"activate_release":
		return clusterCall(ctx, cli, method, raw)
	case "get_cluster_metadata":
		if err := decode(raw, &noArgs{}); err != nil {
			return argumentError(err)
		}
		metadata, err := cli.GetClusterMetadata(ctx)
		if err != nil {
			return sdkError(err)
		}
		return result(canonicalClusterMetadata(metadata))
	case "retire_geo_origin":
		var args retireGeoOriginArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.RetireGeoOrigin(ctx, args.Origin))
	case "resolve_operation":
		var args resolveArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		budget := defaultResolveDeadline
		if args.DeadlineMs != nil {
			deadline, err := milliseconds(args.DeadlineMs)
			if err != nil {
				return unsupported("deadline_ms: %v", err)
			}
			budget = deadline
		}
		resolveCtx, cancel := context.WithTimeout(ctx, budget)
		defer cancel()
		return nullOrError(cli.ResolveOperation(resolveCtx, uint64(args.OperationID)))
	case "abandon_operation":
		var args abandonArgs
		if err := decode(raw, &args); err != nil {
			return argumentError(err)
		}
		return nullOrError(cli.AbandonOperation(ctx, uint64(args.OperationID)))
	default:
		return unsupported("the method %s", method)
	}
}

// next reads the next batch of a reader or the next message of a consumer,
// in the turn of the entity.
func (a *agent) next(ctx context.Context, entity string) reply {
	partitionReader, err := a.reader(ctx, entity)
	if err != nil {
		return sdkError(err)
	}
	if partitionReader != nil {
		return partitionReader.turns.run(ctx, func(ctx context.Context) reply {
			polled, err := partitionReader.reader.Next(ctx)
			if err != nil {
				return sdkError(err)
			}
			return converted(canonicalPolled(polled))
		})
	}
	groupConsumer, err := a.consumer(ctx, entity)
	if err != nil {
		return sdkError(err)
	}
	if groupConsumer != nil {
		return groupConsumer.turns.run(ctx, func(ctx context.Context) reply {
			received, err := groupConsumer.consumer.Next(ctx)
			if err != nil {
				return sdkError(err)
			}
			message, err := canonicalMessage(received.Message)
			if err != nil {
				return failure("result: %v", err)
			}
			return result(receivedMessageResult{PartitionID: received.PartitionID, Message: message})
		})
	}
	return failure("no reader or consumer %q", entity)
}

func noArgsCall(raw json.RawMessage, call func() error) reply {
	if err := decode(raw, &noArgs{}); err != nil {
		return argumentError(err)
	}
	return nullOrError(call())
}

// positionCall calls write with the position of a message of the last poll of
// the client entity.
func (a *agent) positionCall(ctx context.Context, entity string, raw json.RawMessage,
	write func(context.Context, iggcon.Consumer, iggcon.Identifier, iggcon.Identifier, iggcon.ConsumerPosition) error,
) reply {
	var args positionArgs
	if err := decode(raw, &args); err != nil {
		return argumentError(err)
	}
	checkpoint, found, err := a.checkpoint(ctx, entity, args.Checkpoint.Message)
	if err != nil {
		return sdkError(err)
	}
	if !found {
		return failure("the last poll of %s has no message %d", entity, args.Checkpoint.Message)
	}
	// The position calls take a ConsumerPosition, and the SDK has no public
	// call that turns a Checkpoint into one. Its reader copies the three parts
	// of the checkpoint, as here.
	position := iggcon.ConsumerPosition{
		PartitionId: checkpoint.PartitionID(),
		Offset:      checkpoint.Offset(),
		Context:     checkpoint.Context(),
	}
	return nullOrError(write(ctx, args.Consumer.value, args.StreamID.identifier, args.TopicID.identifier, position))
}

func nullOrError(err error) reply {
	if err != nil {
		return sdkError(err)
	}
	return result(nil)
}

func converted[T any](value T, err error) reply {
	if err != nil {
		return failure("result: %v", err)
	}
	return result(value)
}
