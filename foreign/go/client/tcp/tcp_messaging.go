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

package tcp

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"time"

	binaryserialization "github.com/apache/iggy/foreign/go/binary_serialization"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/hash"
	"github.com/apache/iggy/foreign/go/internal/vsr"
)

// SendMessages payload layout a raw request is parsed by.
const (
	sendMetadataLengthSize = 4
	sendMessagesCountSize  = 4
	fieldPrefixSize        = 2
	partitionIdSize        = 4
)

func (c *IggyTcpClient) SendMessages(
	ctx context.Context,
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	partitioning iggcon.Partitioning,
	messages []iggcon.IggyMessage,
) (*iggcon.SendMessagesResponse, error) {
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	ctx, op := c.beginOp(ctx)
	if op != nil {
		defer op.release()
	}
	if len(partitioning.Value) > 255 ||
		(partitioning.Kind != iggcon.Balanced && partitioning.Kind != iggcon.CustomKind && len(partitioning.Value) == 0) {
		return nil, ierror.ErrInvalidKeyValueLength
	}
	if len(messages) == 0 {
		return nil, ierror.ErrInvalidMessagesCount
	}

	// Resolve balanced, key-based and custom routing here so the SDK can cache
	// the topic's partition count and retain its own round-robin position.
	resolved, err := c.resolvePartitioning(ctx, streamId, topicId, partitioning, messages)
	if err != nil {
		return nil, err
	}

	request := &command.SendMessages{
		StreamId: streamId, TopicId: topicId,
		Partitioning: resolved, Messages: messages,
	}
	// The request is encoded once, behind the room of its frame header, into a
	// pooled buffer whose ownership transfers directly to the operation frame
	// without copying. Only a rare ErrPartitionNotFound reroute re-encodes.
	qp := acquireQueryBuf()
	defer releaseQueryBuf(qp)
	var response []byte
	for attempt := 0; ; attempt++ {
		bp := acquireRequestBuf()
		frame, encodeErr := request.AppendBinaryWithin(reserveHeader(*bp), maxPooledBufSize)
		*bp = frame
		if encodeErr != nil {
			releaseRequestBuf(bp)
			return nil, encodeErr
		}
		query, queryErr := appendPartitionQuery((*qp)[:0], command.SendMessagesCode, frame[vsr.HeaderSize:])
		if queryErr != nil {
			releaseRequestBuf(bp)
			return nil, queryErr
		}
		*qp = query
		response, err = c.driveWithOptions(ctx, command.SendMessagesCode, query, frame, &bp, nil, nil, nil, nil)
		if bp != nil {
			releaseRequestBuf(bp)
		}
		if err == nil {
			break
		}
		if !errors.Is(err, ierror.ErrPartitionNotFound) {
			return nil, err
		}
		key := newTopicKey(streamId, topicId)
		c.topics.forgetCount(key)
		if attempt != 0 || partitioning.Kind == iggcon.PartitionIdKind {
			return nil, err
		}
		count, refreshErr := c.topicPartitionsCount(ctx, key)
		if refreshErr != nil {
			return nil, refreshErr
		}
		partition := binary.LittleEndian.Uint32(resolved.Value) % count
		switch partitioning.Kind {
		case iggcon.MessageKey:
			partition = hash.XXHash32(partitioning.Value) % count
		case iggcon.CustomKind:
			if partition, err = c.customPartition(streamId, topicId, messages, count); err != nil {
				return nil, err
			}
		}
		resolved = iggcon.PartitionId(partition)
		request.Partitioning = resolved
	}

	confirmations, err := binaryserialization.DeserializeSendMessagesConfirmations(response)
	if err != nil {
		// The batch already committed. Failing here would make a retrying
		// caller write it twice, so the commit is reported without placement.
		c.logger.Warn("Failed to decode the send confirmations", slog.Any("error", err))
		return &iggcon.SendMessagesResponse{}, nil
	}
	return confirmations, nil
}

// resolvePartitioning turns any partitioning strategy into an explicit
// partition id. An explicit strategy passes through untouched.
func (c *IggyTcpClient) resolvePartitioning(
	ctx context.Context,
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	partitioning iggcon.Partitioning,
	messages []iggcon.IggyMessage,
) (iggcon.Partitioning, error) {
	if partitioning.Kind == iggcon.PartitionIdKind {
		return partitioning, nil
	}
	if partitioning.Kind == iggcon.CustomKind && c.config.partitioner == nil {
		return iggcon.Partitioning{}, fmt.Errorf("%w: custom partitioning needs a client created with a partitioner",
			ierror.ErrInvalidCommand)
	}

	var keyBuf [516]byte
	rawKey := appendTopicKey(keyBuf[:0], streamId, topicId)
	partitionsCount, ok := c.topics.partitionsCountBytes(rawKey)
	if !ok {
		key := newTopicKey(streamId, topicId)
		var err error
		partitionsCount, err = c.topicPartitionsCount(ctx, key)
		if err != nil {
			return iggcon.Partitioning{}, err
		}
	}

	switch partitioning.Kind {
	case iggcon.Balanced:
		if c.config.clientRack != "" {
			key := newTopicKey(streamId, topicId)
			preferred := c.balancedPartitions(ctx, key, partitionsCount)
			return iggcon.PartitionId(c.topics.nextBalancedAmong(key, partitionsCount, preferred)), nil
		}
		return iggcon.PartitionId(c.topics.nextBalancedBytes(rawKey, partitionsCount)), nil
	case iggcon.MessageKey:
		return iggcon.PartitionId(hash.XXHash32(partitioning.Value) % partitionsCount), nil
	case iggcon.CustomKind:
		partition, err := c.customPartition(streamId, topicId, messages, partitionsCount)
		if err != nil {
			return iggcon.Partitioning{}, err
		}
		return iggcon.PartitionId(partition), nil
	default:
		return iggcon.Partitioning{}, ierror.ErrInvalidCommand
	}
}

// customPartition asks the partitioner of the client for the partition of a
// batch sent with Custom partitioning. A partition past the count is a bug in
// the partitioner, not a partition that the server lost, so it is refused here
// with ErrInvalidCommand, without a round trip and without the retry that
// ErrPartitionNotFound would start.
func (c *IggyTcpClient) customPartition(
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	messages []iggcon.IggyMessage,
	partitionsCount uint32,
) (uint32, error) {
	partition, err := c.config.partitioner(streamId, topicId, messages, partitionsCount)
	if err != nil {
		return 0, err
	}
	if partition >= partitionsCount {
		return 0, fmt.Errorf("%w: the partitioner picked partition %d of a topic with %d partitions",
			ierror.ErrInvalidCommand, partition, partitionsCount)
	}
	return partition, nil
}

// topicPartitionsCount reads the partition count of a topic, caching it so a
// send does not pay a metadata round trip per batch.
func (c *IggyTcpClient) topicPartitionsCount(
	ctx context.Context,
	key topicKey,
) (uint32, error) {
	if cached, ok := c.topics.partitionsCount(key); ok {
		return cached, nil
	}

	query := binary.LittleEndian.AppendUint32([]byte(key.stream+key.topic), 0)
	ctx, op := c.beginOp(ctx)
	if op != nil {
		defer op.release()
	}
	c.polls.staleRoute(string(query))
	for {
		if ctx.Err() != nil {
			return 0, ierror.ErrTransientNotAccepted
		}
		select {
		case <-c.closed:
			return 0, ierror.ErrClientShutdown
		default:
		}
		if err := c.waitForRecovery(ctx); err != nil {
			return 0, err
		}
		route, err := c.consumerRoute(ctx, query)
		if err == nil {
			if c.testHookCountLookup != nil {
				c.testHookCountLookup()
			}
			if route.partitionsCount == 0 {
				return 0, ierror.ErrTopicIdNotFound
			}
			return route.partitionsCount, nil
		}
		if c.sessionRecovers(ctx, err) {
			continue
		}
		if !retryBeforeAdmission(err) {
			return 0, err
		}
		deadline, _ := ctx.Deadline()
		if time.Until(deadline) <= replayInterval {
			return 0, ierror.ErrTransientNotAccepted
		}
		if err := c.waitBeforeReplay(ctx, deadline); err != nil {
			if errors.Is(err, ierror.ErrClientShutdown) {
				return 0, err
			}
			return 0, ierror.ErrTransientNotAccepted
		}
	}
}

func (c *IggyTcpClient) PollMessages(
	ctx context.Context,
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	partitionId uint32,
	consumer iggcon.Consumer,
	strategy iggcon.PollingStrategy,
	options iggcon.PollOptions,
) (*iggcon.PolledMessage, error) {
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	if err := strategy.RequirePartition(partitionId); err != nil {
		return nil, err
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}
	if options.Commit.Kind == iggcon.CommitAuto {
		return nil, fmt.Errorf("%w: a poll of one partition has nothing to count for an automatic commit; "+
			"use a partition reader", ierror.ErrInvalidConfiguration)
	}
	return c.pollMessagesDeferred(ctx, streamId, topicId, consumer, strategy, options.Count,
		options.Commit.Kind == iggcon.CommitOnRead, &partitionId, options.Deferred())
}

// pollMessages is the poll of the earlier API: a plain poll without a wait, and
// a group poll without a partition that polls the assignment of the member in turn.
func (c *IggyTcpClient) pollMessages(
	ctx context.Context,
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	consumer iggcon.Consumer,
	strategy iggcon.PollingStrategy,
	count uint32,
	autoCommit bool,
	partitionId *uint32,
) (*iggcon.PolledMessage, error) {
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	ctx, op := c.beginOp(ctx)
	if op != nil {
		defer op.release()
	}
	// A group poll that names no partition is orchestrated client-side: the
	// member fetches its assignment and polls the partitions it owns in turn.
	if consumer.Kind == iggcon.ConsumerKindGroup && partitionId == nil {
		return c.pollGroup(ctx, streamId, topicId, consumer, strategy, count, autoCommit)
	}
	return c.pollPartition(ctx, streamId, topicId, consumer, strategy, count, autoCommit, partitionId, nil)
}

func (c *IggyTcpClient) pollMessagesDeferred(
	ctx context.Context,
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	consumer iggcon.Consumer,
	strategy iggcon.PollingStrategy,
	count uint32,
	autoCommit bool,
	partitionId *uint32,
	options iggcon.DeferredPollOptions,
) (*iggcon.PolledMessage, error) {
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	if consumer.Kind == iggcon.ConsumerKindGroup && partitionId == nil {
		return nil, fmt.Errorf("%w: a deferred group poll needs a partition id; "+
			"use a partition reader to read the whole assignment", ierror.ErrInvalidCommand)
	}
	if err := options.Validate(count); err != nil {
		return nil, err
	}
	ctx, cancel := c.deferredContext(ctx, options.RequestTimeout)
	defer cancel()
	return c.pollPartition(ctx, streamId, topicId, consumer, strategy, count, autoCommit, partitionId, &options)
}

// pollPartition issues one poll against the partition the caller named.
func (c *IggyTcpClient) pollPartition(
	ctx context.Context,
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	consumer iggcon.Consumer,
	strategy iggcon.PollingStrategy,
	count uint32,
	autoCommit bool,
	partitionId *uint32,
	options *iggcon.DeferredPollOptions,
) (*iggcon.PolledMessage, error) {
	request := &command.PollMessages{
		StreamId:    streamId,
		TopicId:     topicId,
		Consumer:    consumer,
		AutoCommit:  autoCommit,
		Strategy:    strategy,
		Count:       count,
		PartitionId: partitionId,
		Deferred:    options,
	}
	buffer, err := c.do(ctx, request)
	if err != nil {
		return nil, err
	}

	return binaryserialization.DeserializeFetchMessagesResponse(buffer)
}

func isPartitionCommand(code command.Code) bool {
	switch code {
	case command.SendMessagesCode, command.PollMessagesCode, command.PollMessagesDeferredCode,
		command.FetchMessagesCode, command.GetOffsetCode, command.StoreOffsetCode, command.DeleteConsumerOffsetCode:
		return true
	default:
		return false
	}
}

// partitionQuery validates the routing target before any network request. The
// returned encoding is also the cache key, shared by sends, polls and offsets.
func partitionQuery(code command.Code, payload []byte) ([]byte, error) {
	return appendPartitionQuery(nil, code, payload)
}

// appendPartitionQuery appends the validated routing query into dst, letting
// hot callers build the key on the stack without heap allocations.
func appendPartitionQuery(dst []byte, code command.Code, payload []byte) ([]byte, error) {
	if code == command.SendMessagesCode {
		cursor := sendMetadataLengthSize
		for index := range 2 {
			if len(payload) < cursor+fieldPrefixSize {
				return nil, ierror.ErrInvalidCommand
			}
			end := cursor + fieldPrefixSize + int(payload[cursor+1])
			if len(payload) < end {
				return nil, ierror.ErrInvalidCommand
			}
			_ = index
			cursor = end
		}
		topicEnd := cursor
		if len(payload) < cursor+fieldPrefixSize {
			return nil, ierror.ErrInvalidCommand
		}
		partEnd := cursor + fieldPrefixSize + int(payload[cursor+1])
		if len(payload) < partEnd {
			return nil, ierror.ErrInvalidCommand
		}
		partitioning := payload[cursor:partEnd]
		switch iggcon.PartitioningKind(partitioning[0]) {
		case iggcon.PartitionIdKind:
			if len(partitioning) != fieldPrefixSize+partitionIdSize {
				return nil, ierror.ErrInvalidCommand
			}
			partition := binary.LittleEndian.Uint32(partitioning[fieldPrefixSize:])
			dst = append(dst, payload[sendMetadataLengthSize:topicEnd]...)
			return binary.LittleEndian.AppendUint32(dst, partition), nil
		case iggcon.Balanced, iggcon.MessageKey:
			return nil, fmt.Errorf("%w: a raw SendMessages needs an explicit partition id; "+
				"use SendMessages for balanced or key partitioning", ierror.ErrFeatureUnavailable)
		default:
			return nil, ierror.ErrInvalidCommand
		}
	}
	topic, position, err := pollTarget(payload)
	if err != nil {
		return nil, err
	}
	if code == command.FetchMessagesCode {
		// A fetch goes to the primary of its first target.
		// Its sender groups the targets by primary.
		targets := position + fetchParametersSize
		if len(payload)-targets < fetchTargetSize {
			return nil, ierror.ErrInvalidCommand
		}
		dst = append(dst, topic...)
		return binary.LittleEndian.AppendUint32(dst, binary.LittleEndian.Uint32(payload[targets:])), nil
	}
	suffix := 0
	switch code {
	case command.PollMessagesCode:
		suffix = pollParametersSize
	case command.PollMessagesDeferredCode:
		suffix = pollParametersSize + deferredParametersSize
	case command.StoreOffsetCode:
		suffix = storeOffsetSuffixSize
	case command.DeleteConsumerOffsetCode:
		suffix = deleteOffsetSuffixSize
	}
	if len(payload)-position != 1+partitionIdSize+suffix || payload[position] > 1 {
		return nil, ierror.ErrInvalidCommand
	}
	partition := binary.LittleEndian.Uint32(payload[position+1:])
	if payload[position] == 0 {
		poll := code == command.PollMessagesCode || code == command.PollMessagesDeferredCode
		if code == command.StoreOffsetCode || code == command.DeleteConsumerOffsetCode ||
			(poll && payload[0] == byte(iggcon.ConsumerKindGroup)) {
			return nil, ierror.ErrInvalidCommand
		}
		partition = 0
	}
	dst = append(dst, topic...)
	return binary.LittleEndian.AppendUint32(dst, partition), nil
}

// pollTarget reads the consumer, the stream and the topic that start a poll,
// a fetch and an offset command. It returns the encoded
// stream and topic, which start the route query of each of their partitions,
// and the position after them.
func pollTarget(payload []byte) ([]byte, int, error) {
	if len(payload) < 1 {
		return nil, 0, ierror.ErrInvalidCommand
	}
	position, streamStart := 1, 0
	for index := range 3 {
		if len(payload)-position < fieldPrefixSize {
			return nil, 0, ierror.ErrInvalidCommand
		}
		end := position + fieldPrefixSize + int(payload[position+1])
		if end > len(payload) {
			return nil, 0, ierror.ErrInvalidCommand
		}
		if index == 0 {
			streamStart = end
		}
		position = end
	}
	return payload[streamStart:position], position, nil
}

// routeQuery is the route cache key of a partition: the encoded stream and
// topic, then the partition id.
func routeQuery(topic []byte, partition uint32) []byte {
	query := append(make([]byte, 0, len(topic)+partitionIdSize), topic...)
	return binary.LittleEndian.AppendUint32(query, partition)
}
