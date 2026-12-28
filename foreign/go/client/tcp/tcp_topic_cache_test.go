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
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/batch"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTopicCache_DropStreamRestartsItsCursorsAndForgetsEveryCount(t *testing.T) {
	cache := topicCache{}
	doomed := topicKey{stream: "doomed", topic: "orders"}
	doomedSibling := topicKey{stream: "doomed", topic: "billing"}
	survivor := topicKey{stream: "kept", topic: "orders"}
	keys := []topicKey{doomed, doomedSibling, survivor}

	for _, key := range keys {
		cache.setPartitionsCount(key, 4, 0)
		cache.nextBalanced(key, 4)
	}

	cache.dropStream("doomed")

	for _, key := range keys {
		_, ok := cache.partitionsCount(key)
		assert.False(t, ok, "the key of another stream may alias the deleted one: %+v", key)
	}
	assert.Equal(t, uint32(1), cache.nextBalanced(survivor, 4),
		"the surviving cursor keeps its position")
	assert.Equal(t, uint32(0), cache.nextBalanced(doomed, 4),
		"the dropped cursor restarts")
}

func TestTopologyChanges_DropTheCachedDiscoveryOfEveryAlias(t *testing.T) {
	ctx := context.Background()
	streamId := numericIdentifier(t, 1)
	topicId := numericIdentifier(t, 2)
	streamName, err := iggcon.NewIdentifier("orders")
	require.NoError(t, err)
	topicName, err := iggcon.NewIdentifier("eu")
	require.NoError(t, err)
	// One topic, cached once under its numeric ids and once under its names.
	numericKey := newTopicKey(streamId, topicId)
	namedKey := newTopicKey(streamName, topicName)
	numericRouteKey := string(routeQuery(append([]byte(numericKey.stream), numericKey.topic...), 0))
	namedRouteKey := string(routeQuery(append([]byte(namedKey.stream), namedKey.topic...), 0))
	aliases := []topicKey{numericKey, namedKey}
	changes := []struct {
		name      string
		operation vsr.Operation
		namedOnly bool
		keepAll   bool
		apply     func(client *IggyTcpClient) error
	}{
		{name: "stream delete", operation: vsr.OperationDeleteStream,
			apply: func(client *IggyTcpClient) error { return client.DeleteStream(ctx, streamId) }},
		{name: "topic delete", operation: vsr.OperationDeleteTopic,
			apply: func(client *IggyTcpClient) error { return client.DeleteTopic(ctx, streamId, topicId) }},
		{name: "partition create", operation: vsr.OperationCreatePartitions,
			apply: func(client *IggyTcpClient) error { return client.CreatePartitions(ctx, streamId, topicId, 1) }},
		{name: "partition delete", operation: vsr.OperationDeletePartitions,
			apply: func(client *IggyTcpClient) error { return client.DeletePartitions(ctx, streamId, topicId, 1) }},
		{name: "topic rename", operation: vsr.OperationUpdateResource, namedOnly: true,
			apply: func(client *IggyTcpClient) error {
				renamed := "renamed-topic"
				return client.UpdateTopic(ctx, streamId, topicId, iggcon.TopicUpdate{Name: &renamed})
			}},
		{name: "stream rename", operation: vsr.OperationUpdateResource, namedOnly: true,
			apply: func(client *IggyTcpClient) error {
				renamed := "renamed-stream"
				return client.UpdateStream(ctx, streamId, iggcon.StreamUpdate{Name: &renamed})
			}},
		{name: "topic expiry update keeps cache", operation: vsr.OperationUpdateResource, keepAll: true,
			apply: func(client *IggyTcpClient) error {
				expiry := iggcon.Duration(time.Hour)
				return client.UpdateTopic(ctx, streamId, topicId, iggcon.TopicUpdate{MessageExpiry: &expiry})
			}},
		{name: "raw partition create", operation: vsr.OperationCreatePartitions,
			apply: func(client *IggyTcpClient) error {
				payload, err := (&command.CreatePartitions{StreamId: streamId, TopicId: topicId, PartitionsCount: 1}).MarshalBinary()
				if err != nil {
					return err
				}
				_, err = client.SendBinaryRequest(ctx, uint32(command.CreatePartitionsCode), payload)
				return err
			}},
	}
	for _, change := range changes {
		t.Run(change.name, func(t *testing.T) {
			client, serverConn := newPipeClient(t)
			serve(serverConn, func(_ int, _ request) []byte {
				return replyFrame(change.operation, resultSection())
			})
			for _, key := range aliases {
				client.topics.setPartitionsCount(key, 3, 0)
			}
			numericLane := laneKey{incarnation: 1, partition: 0}
			namedLane := laneKey{incarnation: 2, partition: 0}
			client.polls.hints = map[laneKey]routeHint{
				numericLane: {fence: client.sessionFence, generation: 1},
				namedLane:   {fence: client.sessionFence, generation: 1},
			}
			client.polls.routes = map[string]pollRoute{
				numericRouteKey: {fence: client.sessionFence, key: numericLane, generation: 1},
				namedRouteKey:   {fence: client.sessionFence, key: namedLane, generation: 1},
			}

			require.NoError(t, change.apply(client))

			_, numericCached := client.topics.partitionsCount(numericKey)
			_, namedCached := client.topics.partitionsCount(namedKey)
			routeFresh := func(routeKey string) bool {
				route := client.polls.routes[routeKey]
				hint := client.polls.hints[route.key]
				return route.cleared == client.polls.cleared && route.generation == hint.generation
			}
			switch {
			case change.keepAll:
				assert.True(t, numericCached, "non-rename update must keep numeric count")
				assert.True(t, namedCached, "non-rename update must keep named count")
				assert.True(t, routeFresh(numericRouteKey), "non-rename update must keep numeric route fresh")
				assert.True(t, routeFresh(namedRouteKey), "non-rename update must keep named route fresh")
			case change.namedOnly:
				assert.True(t, numericCached, "rename must keep numeric count")
				assert.False(t, namedCached, "rename must invalidate named count")
				assert.True(t, routeFresh(numericRouteKey), "rename must keep numeric route fresh")
				assert.False(t, routeFresh(namedRouteKey), "rename must stale named route")
			default:
				assert.False(t, numericCached, "topology change must drop numeric count")
				assert.False(t, namedCached, "topology change must drop named count")
				assert.False(t, routeFresh(numericRouteKey), "topology change must stale numeric route")
				assert.False(t, routeFresh(namedRouteKey), "topology change must stale named route")
			}
		})
	}
	t.Run("resolved partition create", func(t *testing.T) {
		var allowCommit atomic.Bool
		var server *testListener
		server = listenVSR(t, nil, func(_, _ int, read request) []byte {
			switch {
			case read.operation() == vsr.OperationRegister:
				return registerReplyFrame(7, managedLinkSession)
			case read.code() == uint32(command.BindSessionCode):
				return bindReplyFrame(7, read.sessionID())
			case read.code() == uint32(command.GetClusterMetadataCode):
				return clusterMetadataFrame(t, 0, server.address())
			case read.operation() == vsr.OperationCreatePartitions:
				if !allowCommit.Load() {
					return nil
				}
				return replyFrame(vsr.OperationCreatePartitions, resultSection())
			default:
				return replyFrame(read.operation(), nil)
			}
		})
		client := newDialingClient(t, server.address(), WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
		require.NoError(t, client.Connect(ctx))
		shortCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		defer cancel()
		err := client.CreatePartitions(shortCtx, streamId, topicId, 1)
		var uncertain ierror.OperationUncertain
		require.ErrorAs(t, err, &uncertain)

		allowCommit.Store(true)
		for _, key := range aliases {
			client.topics.setPartitionsCount(key, 3, 0)
			client.polls.routes = map[string]pollRoute{"cached": {}}
		}
		require.NoError(t, client.ResolveOperation(ctx, uncertain.OperationID))
		for _, key := range aliases {
			_, cached := client.topics.partitionsCount(key)
			assert.False(t, cached, "the count cached under %+v", key)
			for _, route := range client.polls.routes {
				assert.NotEqual(t, client.polls.cleared, route.cleared, "the route is stale")
			}
		}
	})
}

func TestDeleteStream_DropsTheCachedTopicsOfTheStream(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		switch {
		case read.operation() == vsr.OperationSendMessages:
			return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
		case read.operation() == vsr.OperationDeleteStream:
			return replyFrame(vsr.OperationDeleteStream, resultSection())
		default:
			return replyFrame(vsr.OperationNonReplicated, topicDetailsBody(t, 2))
		}
	})

	streamId := numericIdentifier(t, 1)
	topicId := numericIdentifier(t, 1)
	message, err := iggcon.NewIggyMessage([]byte("payload"))
	require.NoError(t, err)

	balancedSend := func() {
		_, err := client.SendMessages(context.Background(),
			streamId, topicId, iggcon.None(), []iggcon.IggyMessage{message})
		require.NoError(t, err)
	}
	balancedSend()
	require.NoError(t, client.DeleteStream(context.Background(), streamId))
	balancedSend()

	metadataReads := 0
	for _, read := range server.recorded() {
		if read.code() == uint32(command.GetPartitionRouteCode) {
			metadataReads++
		}
	}
	assert.Equal(t, 2, metadataReads,
		"a send after the stream delete rereads the topic instead of trusting the dead cache")
}

func TestBalancedSendRetriesThePartitionCountRouteWithoutChangingCoordinator(t *testing.T) {
	client, serverConn := newPipeClient(t)
	client.metadataWatermark.Store(42)
	routes := 0
	server := serve(serverConn, func(_ int, read request) []byte {
		if read.code() == uint32(command.GetPartitionRouteCode) {
			routes++
			assert.Equal(t, uint64(42), stampedContext(t, read).MetadataOp)
			if routes == 1 {
				return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.TransientNotAcceptedCode), nil)
			}
			return pollRoutingReply(t, read, 0, 42)
		}
		return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
	})
	stream, topic, _ := groupConsumer(t)
	message, err := iggcon.NewIggyMessage([]byte("balanced"))
	require.NoError(t, err)

	_, err = client.SendMessages(context.Background(), stream, topic, iggcon.None(), []iggcon.IggyMessage{message})

	require.NoError(t, err)
	reads := server.recorded()
	require.Len(t, reads, 3)
	assert.Equal(t, 2, requestCount(reads, command.GetPartitionRouteCode))
	assert.Equal(t, uint32(0), reads[2].partitionID(t))
	assert.Equal(t, reads[0].clientID(), reads[2].clientID())
}

func TestBalancedSendStopsWhenPartitionDiscoveryCannotFinish(t *testing.T) {
	for _, test := range []struct {
		name    string
		timeout time.Duration
		stop    string
		lookups int
		want    error
	}{
		{"cancelled before lookup", time.Second, "cancel", 0, ierror.ErrTransientNotAccepted},
		{"closed before lookup", time.Second, "close", 0, ierror.ErrClientShutdown},
		{"no time to retry", replayInterval / 2, "", 1, ierror.ErrTransientNotAccepted},
		{"cancelled during backoff", time.Second, "cancel", 1, ierror.ErrTransientNotAccepted},
		{"closed during backoff", time.Second, "close", 1, ierror.ErrClientShutdown},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, conn := newPipeClient(t)
				server := serve(conn, func(_ int, read request) []byte {
					return statusReplyFrame(read.operation(), uint32(ierror.TransientNotAcceptedCode), nil)
				})
				stream, topic, _ := groupConsumer(t)
				message, err := iggcon.NewIggyMessage([]byte("balanced"))
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), test.timeout)
				defer cancel()
				stop := func() {
					switch test.stop {
					case "close":
						require.NoError(t, client.Close())
					case "cancel":
						cancel()
					}
				}
				if test.lookups == 0 {
					stop()
				}
				done := make(chan error, 1)
				go func() {
					_, err := client.SendMessages(ctx, stream, topic, iggcon.None(), []iggcon.IggyMessage{message})
					done <- err
				}()
				synctest.Wait()
				if test.lookups > 0 {
					stop()
				}
				require.ErrorIs(t, receive(t, done, "the balanced send"), test.want)
				reads := server.recorded()
				require.Len(t, reads, test.lookups)
				require.Equal(t, test.lookups, requestCount(reads, command.GetPartitionRouteCode))
				_, cached := client.topics.partitionsCount(newTopicKey(stream, topic))
				require.False(t, cached)
			})
		})
	}
}

func TestBalancedSendSucceedsWhenTopicCacheClearsAfterLookup(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, read request) []byte {
		if read.code() == uint32(command.GetPartitionRouteCode) {
			return pollRoutingReply(t, read, 0, 10)
		}
		return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
	})
	stream, topic, _ := groupConsumer(t)
	message, err := iggcon.NewIggyMessage([]byte("balanced"))
	require.NoError(t, err)

	cleared := false
	client.testHookCountLookup = func() {
		client.topics.invalidateAll()
		cleared = true
	}
	_, err = client.SendMessages(t.Context(), stream, topic, iggcon.None(), []iggcon.IggyMessage{message})
	require.NoError(t, err)
	require.True(t, cleared)
}

func TestBalancedSendRetriesPartitionCountLookupAfterTransientNotCommitted(t *testing.T) {
	var rosterAttempts atomic.Int32
	var server *testListener
	server = listenVSR(t, nil, func(_, _ int, read request) []byte {
		switch {
		case read.operation() == vsr.OperationRegister:
			return registerReplyFrame(7, managedLinkSession)
		case read.code() == uint32(command.BindSessionCode):
			return bindReplyFrame(7, read.sessionID())
		case read.code() == uint32(command.GetClusterMetadataCode):
			if rosterAttempts.Add(1) == 2 {
				// Close connection during roster read so consumerRoute returns ErrTransientNotCommitted.
				return nil
			}
			return clusterMetadataFrame(t, 0, server.address())
		case read.code() == uint32(command.GetPartitionRouteCode):
			return pollRoutingReply(t, read, 0, 10)
		case read.operation() == vsr.OperationSendMessages:
			return replyFrame(vsr.OperationSendMessages, zeroConfirmations())
		default:
			return replyFrame(read.operation(), nil)
		}
	})
	client := newDialingClient(t, server.address(), WithAutoLogin(NewUsernamePasswordCredentials("iggy", "iggy")))
	ctx, cancel := context.WithTimeout(context.Background(), managedLinkTestBudget)
	defer cancel()
	require.NoError(t, client.Connect(ctx))
	// Clear hasRoster so topicPartitionsCount triggers a roster read whose link closes.
	client.links.hasRoster.Store(false)

	stream, topic, _ := groupConsumer(t)
	message, err := iggcon.NewIggyMessage([]byte("balanced"))
	require.NoError(t, err)
	_, err = client.SendMessages(ctx, stream, topic, iggcon.None(), []iggcon.IggyMessage{message})
	require.NoError(t, err, "topicPartitionsCount must retry after ErrTransientNotCommitted")
	assert.GreaterOrEqual(t, rosterAttempts.Load(), int32(3))
}

func TestPartitionRouteRefreshReplacesTheCachedPartitionCount(t *testing.T) {
	client, serverConn := newPipeClient(t)
	routes, polls := 0, 0
	serve(serverConn, func(_ int, read request) []byte {
		if read.code() == uint32(command.GetPartitionRouteCode) {
			routes++
			answer := pollRoutingReply(t, read, 0, 1)
			binary.LittleEndian.PutUint32(answer[vsr.HeaderSize+16:], uint32(routes-1))
			binary.LittleEndian.PutUint32(answer[vsr.HeaderSize+20:], uint32(routes+1))
			return answer
		}
		polls++
		if polls == 2 {
			return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.NotPrimaryCode), nil)
		}
		return replyFrame(vsr.OperationNonReplicated, emptyBatchBody(0))
	})
	stream, topic, group := groupConsumer(t)
	consumer := iggcon.NewSingleConsumer(group.Id)
	for _, expected := range []uint32{2, 3} {
		_, err := client.pollMessages(context.Background(), stream, topic, consumer,
			iggcon.NextPollingStrategy(), 1, false, nil)
		require.NoError(t, err)
		count, exists := client.topics.partitionsCount(newTopicKey(stream, topic))
		require.True(t, exists)
		assert.Equal(t, expected, count)
	}
}

func TestBalancedSendReselectsOnceAfterPartitionDisappears(t *testing.T) {
	client, peer := newRosterPipeClient(t)
	stream, topic, _ := groupConsumer(t)
	key := newTopicKey(stream, topic)
	client.topics.setPartitionsCount(key, 4, 0)
	for range 3 {
		client.topics.nextBalanced(key, 4)
	}
	var sends []request
	server := serve(peer, func(_ int, read request) []byte {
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
	payload := []byte("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")
	message, err := iggcon.NewIggyMessage(payload)
	require.NoError(t, err)
	_, err = client.SendMessages(context.Background(), stream, topic, iggcon.None(), []iggcon.IggyMessage{message})
	require.NoError(t, err)
	require.Len(t, sends, 3)
	require.Equal(t, uint32(3), sends[0].partitionID(t))
	require.Equal(t, uint32(3), sends[1].partitionID(t))
	require.Equal(t, sends[0].requestID(), sends[1].requestID())
	require.Equal(t, uint32(1), sends[2].partitionID(t))
	require.Less(t, sends[0].requestID(), sends[2].requestID())
	firstBatch := sendMetadataLengthSize + int(binary.LittleEndian.Uint32(sends[0].payload))
	secondBatch := sendMetadataLengthSize + int(binary.LittleEndian.Uint32(sends[2].payload))
	require.Equal(t, sends[0].payload[firstBatch:], sends[2].payload[secondBatch:], "reselection preserves the encoded batch")
	payloadStart := secondBatch + batch.HeaderSize + batch.MessageHeaderSize
	require.Equal(t, payload, sends[2].payload[payloadStart:payloadStart+len(payload)])
	require.Equal(t, uint32(0), client.topics.nextBalanced(key, 2), "reselection does not advance the producer cursor twice")
	require.GreaterOrEqual(t, requestCount(server.recorded(), command.GetPartitionRouteCode), 2)
}

func TestBalancedSendReselectionPreservesMetadataFloorAgainstLaggingNode(t *testing.T) {
	var leaderRefused atomic.Bool
	fixture := newPrimaryPollFixture(t, func(primary, _ int, read request) ([]byte, bool) {
		if read.code() == uint32(command.GetPartitionRouteCode) {
			// Lagging backup still has the deleted topic's incarnation (5), older
			// metadata op (100), and stale count (2).
			reply := pollRoutingReply(t, read, uint8(primary+1), 100)
			binary.LittleEndian.PutUint64(reply[vsr.HeaderSize:], 5)
			binary.LittleEndian.PutUint32(reply[vsr.HeaderSize+20:], 2)
			return reply, true
		}
		return nil, false
	}, func(_ int, read request) ([]byte, bool) {
		if read.code() == uint32(command.GetPartitionRouteCode) {
			if leaderRefused.CompareAndSwap(false, true) {
				return statusReplyFrame(read.operation(), uint32(ierror.TransientNotAcceptedCode), nil), true
			}
			reply := pollRoutingReply(t, read, 1, 200)
			binary.LittleEndian.PutUint64(reply[vsr.HeaderSize:], 20)
			binary.LittleEndian.PutUint32(reply[vsr.HeaderSize+20:], 3)
			return reply, true
		}
		return nil, false
	})
	awaitReplicaLinks(t, fixture)
	stream, topic, _ := groupConsumer(t)
	key := newTopicKey(stream, topic)
	query := binary.LittleEndian.AppendUint32([]byte(key.stream+key.topic), 0)
	// Seed a newer route for partition 0 of the recreated topic (incarnation 20, op 200, count 3).
	_, err := fixture.client.acceptLookup(fixture.client.sessionFence, string(query), query, iggcon.PartitionRoute{
		Incarnation:     20,
		MetadataOp:      200,
		PartitionsCount: 3,
		PrimaryReplica:  1,
	}, 0)
	require.NoError(t, err)
	// Forget the count (as after ErrPartitionNotFound) and re-read it.
	fixture.client.topics.forgetCount(key)

	ctx, cancel := context.WithTimeout(context.Background(), managedLinkTestBudget)
	defer cancel()
	count, err := fixture.client.topicPartitionsCount(ctx, key)
	require.NoError(t, err)
	require.Equal(t, uint32(3), count, "re-reading partition count must keep the metadata floor and reject lagging count 2")
}

func TestTopicCacheBoundsCountsAndBalancedCursors(t *testing.T) {
	cache := topicCache{}
	for index := 0; index <= maxCachedTopics; index++ {
		key := topicKey{stream: "stream", topic: fmt.Sprint(index)}
		cache.setPartitionsCount(key, 4, 0)
		cache.nextBalanced(key, 4)
	}
	require.Len(t, cache.partitionsCounts, maxCachedTopics)
	require.Len(t, cache.balancedCursors, maxCachedTopics)
	latest := topicKey{stream: "stream", topic: fmt.Sprint(maxCachedTopics)}
	count, found := cache.partitionsCount(latest)
	require.True(t, found)
	require.Equal(t, uint32(4), count)
	require.Equal(t, uint32(1), cache.nextBalanced(latest, 4))
}

func TestBalancedSendDoesNotReselectAfterUncertaintyThenUnprovedMissingPartition(t *testing.T) {
	client, peer := newRosterPipeClient(t)
	var sends int
	server := servePartitionOperations(t, peer, func(_ int, read request) []byte {
		if read.code() == uint32(command.GetClusterMetadataCode) {
			return clusterMetadataFrame(t, 0, "127.0.0.1:8090")
		}
		sends++
		code := ierror.TransientNotCommittedCode
		if sends > 1 {
			code = ierror.PartitionNotFoundCode
		}
		return statusReplyFrame(read.operation(), uint32(code), nil)
	})
	stream, topic, _ := groupConsumer(t)
	message, err := iggcon.NewIggyMessage([]byte("uncertain"))
	require.NoError(t, err)
	_, err = client.SendMessages(context.Background(), stream, topic, iggcon.None(), []iggcon.IggyMessage{message})
	var uncertain ierror.OperationUncertain
	require.ErrorAs(t, err, &uncertain)
	require.Equal(t, 3, sends)
	require.Equal(t, 1, requestCount(server.recorded(), command.GetPartitionRouteCode))
	_, cached := client.topics.partitionsCount(newTopicKey(stream, topic))
	require.True(t, cached)
}

func TestTopicCache_EvictsZeroedEntriesFirstAndSeedsEvictedFloor(t *testing.T) {
	cache := topicCache{}
	zeroed := topicKey{stream: "s", topic: "zeroed"}
	cache.setPartitionsCount(zeroed, 4, 50)
	cache.forgetCount(zeroed)

	for i := 1; i < maxCachedTopics; i++ {
		cache.setPartitionsCount(topicKey{stream: "s", topic: fmt.Sprint(i)}, 4, 10)
	}
	require.Len(t, cache.partitionsCounts, maxCachedTopics)

	// Inserting one more topic must evict the zeroed entry rather than any live topic.
	fresh := topicKey{stream: "s", topic: "fresh"}
	entry, count := cache.setPartitionsCount(fresh, 6, 55)
	require.NotNil(t, entry)
	assert.Equal(t, uint32(6), count)
	assert.Equal(t, uint64(50), cache.metadataFloor(topicKey{stream: "s", topic: "unseen"}))
	for i := 1; i < maxCachedTopics; i++ {
		_, ok := cache.partitionsCount(topicKey{stream: "s", topic: fmt.Sprint(i)})
		require.True(t, ok, "live topic %d must survive eviction while a zeroed entry exists", i)
	}

	// A late lookup below the evicted floor must be rejected.
	staleEntry, staleCount := cache.setPartitionsCount(zeroed, 4, 40)
	assert.Nil(t, staleEntry)
	assert.Zero(t, staleCount)
}
