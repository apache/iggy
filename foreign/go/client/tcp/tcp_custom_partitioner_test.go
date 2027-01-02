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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// partitionerCall records the arguments of one call to a PartitionerFunc.
type partitionerCall struct {
	streamId, topicId iggcon.Identifier
	messages          []iggcon.IggyMessage
	partitionsCount   uint32
}

// usePartitioner gives the client a partitioner that records its calls and
// answers with pick.
func usePartitioner(client *IggyTcpClient, pick func(partitionsCount uint32) (uint32, error)) func() []partitionerCall {
	var mu sync.Mutex
	var calls []partitionerCall
	client.config.partitioner = func(streamId, topicId iggcon.Identifier, messages []iggcon.IggyMessage, partitionsCount uint32) (uint32, error) {
		mu.Lock()
		calls = append(calls, partitionerCall{streamId, topicId, messages, partitionsCount})
		mu.Unlock()
		return pick(partitionsCount)
	}
	return func() []partitionerCall {
		mu.Lock()
		defer mu.Unlock()
		return append([]partitionerCall(nil), calls...)
	}
}

func sendOperations(recorded []request) []request {
	var sends []request
	for _, read := range recorded {
		if read.operation() == vsr.OperationSendMessages {
			sends = append(sends, read)
		}
	}
	return sends
}

func TestSendMessages_SendsTheBatchToThePartitionThePartitionerPicks(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		if read.operation() == vsr.OperationSendMessages {
			return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
		}
		return replyFrame(vsr.OperationNonReplicated, topicDetailsBody(t, 4))
	}, 4)
	calls := usePartitioner(client, func(uint32) (uint32, error) { return 2, nil })
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	stream, topic := numericIdentifier(t, 1), numericIdentifier(t, 7)

	_, err = client.SendMessages(context.Background(), stream, topic, iggcon.Custom(), []iggcon.IggyMessage{message})

	require.NoError(t, err)
	sends := sendOperations(server.recorded())
	require.Len(t, sends, 1)
	assert.Equal(t, uint32(2), sends[0].partitionID(t))
	require.Len(t, calls(), 1)
	call := calls()[0]
	assert.Equal(t, stream, call.streamId)
	assert.Equal(t, topic, call.topicId)
	assert.Equal(t, uint32(4), call.partitionsCount)
	require.Len(t, call.messages, 1)
	assert.Equal(t, []byte("payload"), call.messages[0].Payload)
}

func TestSendMessages_ReturnsTheErrorOfThePartitionerWithoutSending(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		if read.operation() == vsr.OperationSendMessages {
			return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
		}
		return replyFrame(vsr.OperationNonReplicated, topicDetailsBody(t, 4))
	}, 4)
	refused := errors.New("no tenant")
	usePartitioner(client, func(uint32) (uint32, error) { return 0, refused })
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)

	_, err = client.SendMessages(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 1), iggcon.Custom(), []iggcon.IggyMessage{message})

	require.ErrorIs(t, err, refused)
	assert.Empty(t, sendOperations(server.recorded()))
}

func TestSendMessages_RefusesAPartitionPastTheCountWithoutARoundTrip(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		if read.operation() == vsr.OperationSendMessages {
			return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
		}
		return replyFrame(vsr.OperationNonReplicated, topicDetailsBody(t, 4))
	}, 4)
	usePartitioner(client, func(count uint32) (uint32, error) { return count, nil })
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)

	_, err = client.SendMessages(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 1), iggcon.Custom(), []iggcon.IggyMessage{message})

	require.ErrorIs(t, err, ierror.ErrInvalidCommand)
	assert.Contains(t, err.Error(), "partition 4 of a topic with 4 partitions")
	assert.Empty(t, sendOperations(server.recorded()))
}

func TestSendMessages_RefusesCustomPartitioningWithoutAPartitioner(t *testing.T) {
	for name, partitioning := range map[string]iggcon.Partitioning{
		"Custom()":  iggcon.Custom(),
		"bare kind": {Kind: iggcon.CustomKind},
	} {
		t.Run(name, func(t *testing.T) {
			client, serverConn := newPipeClient(t)
			server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
				return replyFrame(read.operation(), zeroConfirmations())
			})
			message, err := iggcon.NewIggyMessage([]byte("payload"))
			require.NoError(t, err)

			_, err = client.SendMessages(context.Background(),
				numericIdentifier(t, 1), numericIdentifier(t, 1), partitioning, []iggcon.IggyMessage{message})

			require.ErrorIs(t, err, ierror.ErrInvalidCommand)
			assert.Empty(t, server.recorded())
		})
	}
}

// The server refuses a partition that disappeared, and refuses it again after
// the client reads the route once more. Only then does the client forget the
// count, read it again and ask the partitioner once more, as it reselects for
// balanced and key partitioning.
func TestCustomSendAsksThePartitionerAgainAfterThePartitionDisappears(t *testing.T) {
	client, peer := newRosterPipeClient(t)
	stream, topic, _ := groupConsumer(t)
	key := newTopicKey(stream, topic)
	client.topics.setPartitionsCount(key, 4, 0)
	var sends []request
	serve(peer, func(_ int, read request) []byte {
		if read.code() == uint32(command.GetClusterMetadataCode) {
			return clusterMetadataFrame(t, 0, "127.0.0.1:8090")
		}
		if read.code() == uint32(command.GetPartitionRouteCode) {
			reply := pollRoutingReply(t, read, 0, 1)
			binary.LittleEndian.PutUint32(reply[vsr.HeaderSize+20:], 2)
			return reply
		}
		sends = append(sends, read)
		if read.partitionID(t) >= 2 {
			return statusReplyFrame(read.operation(), uint32(ierror.PartitionNotFoundCode), nil)
		}
		return replyFrame(read.operation(), zeroConfirmations())
	})
	calls := usePartitioner(client, func(count uint32) (uint32, error) { return count - 1, nil })
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)

	_, err = client.SendMessages(context.Background(), stream, topic, iggcon.Custom(), []iggcon.IggyMessage{message})

	require.NoError(t, err)
	require.Len(t, sends, 3)
	assert.Equal(t, uint32(3), sends[0].partitionID(t))
	assert.Equal(t, sends[0].requestID(), sends[1].requestID(), "the first refusal is retried as it is")
	assert.Equal(t, uint32(1), sends[2].partitionID(t))
	var counts []uint32
	for _, call := range calls() {
		counts = append(counts, call.partitionsCount)
	}
	assert.Equal(t, []uint32{4, 2}, counts)
}

// The partitioner gets one more call after a confirmed refusal, not one per
// refusal: when the partition it picks the second time is refused too, the
// send fails.
func TestCustomSendAsksThePartitionerOnlyOnceMoreWhenThePartitionIsRefusedAgain(t *testing.T) {
	client, peer := newRosterPipeClient(t)
	stream, topic, _ := groupConsumer(t)
	client.topics.setPartitionsCount(newTopicKey(stream, topic), 4, 0)
	var sends []request
	serve(peer, func(_ int, read request) []byte {
		if read.code() == uint32(command.GetClusterMetadataCode) {
			return clusterMetadataFrame(t, 0, "127.0.0.1:8090")
		}
		if read.code() == uint32(command.GetPartitionRouteCode) {
			reply := pollRoutingReply(t, read, 0, 1)
			binary.LittleEndian.PutUint32(reply[vsr.HeaderSize+20:], 2)
			return reply
		}
		sends = append(sends, read)
		return statusReplyFrame(read.operation(), uint32(ierror.PartitionNotFoundCode), nil)
	})
	calls := usePartitioner(client, func(count uint32) (uint32, error) { return count - 1, nil })
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)

	_, err = client.SendMessages(context.Background(), stream, topic, iggcon.Custom(), []iggcon.IggyMessage{message})

	require.ErrorIs(t, err, ierror.ErrPartitionNotFound)
	var partitions []uint32
	for _, send := range sends {
		if partition := send.partitionID(t); len(partitions) == 0 || partitions[len(partitions)-1] != partition {
			partitions = append(partitions, partition)
		}
	}
	assert.Equal(t, []uint32{3, 1}, partitions)
	assert.Len(t, calls(), 2)
}

// ResolveOperation replays the frame of an uncertain send, with the partition
// that it already names, so it never asks the partitioner again.
func TestResolveOperationReplaysACustomSendWithoutThePartitioner(t *testing.T) {
	client, serverConn := newOfflinePipeClient(t)
	var resolving atomic.Bool
	server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		switch {
		case read.operation() != vsr.OperationSendMessages:
			return nil
		case resolving.Load():
			return committedReply(read, 0)
		default:
			// 57 leaves the send uncertain, until its caller stops waiting.
			return statusReplyFrame(read.operation(), uint32(ierror.TransientNotCommittedCode), nil)
		}
	})
	stream, topic := numericIdentifier(t, 1), numericIdentifier(t, 2)
	client.topics.setPartitionsCount(newTopicKey(stream, topic), 4, 0)
	calls := usePartitioner(client, func(uint32) (uint32, error) { return 2, nil })
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	_, err = client.SendMessages(ctx, stream, topic, iggcon.Custom(), []iggcon.IggyMessage{message})

	var uncertain ierror.OperationUncertain
	require.ErrorAs(t, err, &uncertain)
	require.Len(t, calls(), 1)
	resolving.Store(true)
	resolveCtx, cancelResolve := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelResolve()
	require.NoError(t, client.ResolveOperation(resolveCtx, uncertain.OperationID))

	assert.Len(t, calls(), 1)
	sends := sendOperations(server.recorded())
	require.Greater(t, len(sends), 1)
	for _, send := range sends {
		assert.Equal(t, uint32(2), send.partitionID(t))
	}
}
