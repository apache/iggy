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
	"log/slog"
	"maps"
	"slices"
	"strings"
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

const testRack = "zone-a"

func testTopicKey(t *testing.T) topicKey {
	t.Helper()
	streamId, topicId, _ := groupConsumer(t)
	return newTopicKey(streamId, topicId)
}

// testRacks places node 0 in zone-b, nodes 1 and 2 in zone-a and node 3 in
// zone-c, with each partition below four in sync on all of them.
func testRacks(t *testing.T) *rackCache {
	t.Helper()
	racks := &rackCache{}
	racks.setNodes(map[uint8]string{0: "zone-b", 1: testRack, 2: testRack, 3: "zone-c"})
	inSync := make(map[uint32][]uint8)
	for partition := range uint32(4) {
		inSync[partition] = []uint8{0, 1, 2, 3}
	}
	racks.setTopic(testTopicKey(t), inSync)
	return racks
}

func readNode(t *testing.T, racks *rackCache, rack string, partition uint32, primary uint8, now time.Time) uint8 {
	t.Helper()
	nodes := []uint8{primary}
	racks.readNodes(rack, testTopicKey(t), []uint32{partition}, nodes, now)
	return nodes[0]
}

func TestReadNode_SpreadsPartitionsOverTheInSyncReplicasInTheRack(t *testing.T) {
	racks := testRacks(t)
	now := time.Now()
	partitions := []uint32{0, 1, 2, 3}
	nodes := []uint8{0, 0, 0, 0}

	racks.readNodes(testRack, testTopicKey(t), partitions, nodes, now)

	assert.Equal(t, []uint8{1, 2, 1, 2}, nodes)
}

func TestReadNode_ReadsFromAPrimaryInTheRackOrWithoutAReplicaThere(t *testing.T) {
	racks := testRacks(t)
	now := time.Now()

	assert.Equal(t, uint8(2), readNode(t, racks, testRack, 1, 2, now))
	assert.Equal(t, uint8(3), readNode(t, racks, "zone-c", 1, 0, now))
	assert.Equal(t, uint8(0), readNode(t, racks, "zone-d", 1, 0, now))
}

func TestReadNode_SkipsAReplicaOutOfSync(t *testing.T) {
	racks := testRacks(t)
	racks.setTopic(testTopicKey(t), map[uint32][]uint8{0: {0, 2, 3}})
	now := time.Now()

	assert.Equal(t, uint8(2), readNode(t, racks, testRack, 0, 0, now))
	assert.Equal(t, uint8(0), readNode(t, racks, testRack, 1, 0, now))
}

func TestReadNode_ReadsElsewhereUntilAPauseEnds(t *testing.T) {
	racks := testRacks(t)
	now := time.Now()

	racks.pauseNode(1, now)
	assert.Equal(t, uint8(2), readNode(t, racks, testRack, 0, 0, now))
	racks.pausePartitions(testTopicKey(t), []uint32{1}, now)
	assert.Equal(t, uint8(0), readNode(t, racks, testRack, 1, 0, now))

	later := now.Add(replicaReadPause)
	assert.Equal(t, uint8(1), readNode(t, racks, testRack, 0, 0, later))
	assert.Equal(t, uint8(2), readNode(t, racks, testRack, 1, 0, later))
}

func TestReadNode_ReadsATopicWithoutInSyncReplicasFromThePrimary(t *testing.T) {
	racks := testRacks(t)
	other := topicKey{stream: "other", topic: "topic"}
	nodes := []uint8{0}

	racks.readNodes(testRack, other, []uint32{0}, nodes, time.Now())

	assert.Equal(t, []uint8{0}, nodes)
}

func TestRackCache_HandsEachLookupToOneCallerPerTTL(t *testing.T) {
	racks := &rackCache{}
	now := time.Now()
	key := testTopicKey(t)

	assert.True(t, racks.claimNodes(now))
	assert.False(t, racks.claimNodes(now))
	assert.True(t, racks.claimNodes(now.Add(racksTTL)))
	assert.True(t, racks.claimTopic(key, now))
	assert.False(t, racks.claimTopic(key, now))
}

func TestRackCache_OwesARefreshOnlyWhileALookupIsDue(t *testing.T) {
	key := testTopicKey(t)
	other := topicKey{stream: key.stream, topic: "other"}
	now := time.Now()
	empty := &rackCache{}
	assert.True(t, empty.refreshDue(testRack, key, now))
	require.True(t, empty.claimNodes(now))
	assert.False(t, empty.refreshDue(testRack, key, now), "another caller looks the racks up, and no node is known in the rack")

	racks := testRacks(t)
	require.True(t, racks.claimNodes(now))
	require.True(t, racks.claimTopic(key, now))
	assert.False(t, racks.refreshDue(testRack, key, now))
	assert.True(t, racks.refreshDue(testRack, other, now), "a topic not listed yet")
	assert.False(t, racks.refreshDue("zone-d", other, now), "no node in the rack, so no in-sync replicas to list")
	assert.True(t, racks.refreshDue(testRack, key, now.Add(racksTTL)))
}

func TestRackCache_ServesAKeptBalancedSetUntilItOrTheRacksAreDue(t *testing.T) {
	key := testTopicKey(t)
	now := time.Now()
	racks := testRacks(t)
	require.True(t, racks.claimNodes(now))
	_, cached := racks.cachedBalanced(key, 4, now)
	assert.False(t, cached)
	balanced := racks.balancedPartitions(testRack, key, 4, now, func(uint32) (uint8, bool) { return 1, true })

	kept, cached := racks.cachedBalanced(key, 4, now)
	assert.True(t, cached)
	assert.Equal(t, balanced, kept)
	_, cached = racks.cachedBalanced(key, 5, now)
	assert.False(t, cached)
	_, cached = racks.cachedBalanced(key, 4, now.Add(balancedPartitionsTTL))
	assert.False(t, cached)
	racks.retryNodes(now.Add(-racksRetry))
	_, cached = racks.cachedBalanced(key, 4, now)
	assert.False(t, cached, "the racks of the nodes need a lookup first")
}

// Once the racks, the in-sync replicas and the balanced set are cached, a
// read and a balanced send take them without a lookup and without
// allocating a budget for one.
func TestRackLookups_ACacheHitAllocatesNothing(t *testing.T) {
	client, _ := newPipeClient(t)
	client.config.clientRack = testRack
	key := testTopicKey(t)
	now := time.Now()
	require.True(t, client.racks.claimNodes(now))
	client.racks.setNodes(map[uint8]string{0: "zone-b", 1: testRack, 2: "zone-b"})
	require.True(t, client.racks.claimTopic(key, now))
	client.racks.setTopic(key, map[uint32][]uint8{0: {1, 2}, 1: {1, 2}, 2: {1, 2}, 3: {1, 2}})
	topic := []byte(key.stream + key.topic)
	for partition, primary := range map[uint32]uint8{0: 1, 1: 2, 2: 1, 3: 2} {
		query := routeQuery(topic, partition)
		_, err := client.acceptLookup(client.sessionFence, string(query), query,
			iggcon.PartitionRoute{Incarnation: 17, PartitionsCount: 4, PrimaryReplica: primary}, 0)
		require.NoError(t, err)
	}
	ctx := context.Background()
	require.Equal(t, []uint32{0, 2}, client.balancedPartitions(ctx, key, 4))

	var balanced []uint32
	allocs := testing.AllocsPerRun(100, func() {
		client.refreshRacks(ctx, key)
		balanced = client.balancedPartitions(ctx, key, 4)
	})

	assert.Zero(t, allocs)
	assert.Equal(t, []uint32{0, 2}, balanced)
}

func TestPreferredPartitions_PrefersLocalAndUnknownPrimaries(t *testing.T) {
	inRack := func(partition uint32) (bool, bool) {
		switch partition {
		case 0, 3:
			return true, true
		case 1:
			return false, true
		default:
			return false, false
		}
	}
	preferred, everyKnown := preferredPartitions(5, inRack)
	assert.Equal(t, []uint32{0, 2, 3, 4}, preferred)
	assert.False(t, everyKnown)

	preferred, everyKnown = preferredPartitions(3, func(partition uint32) (bool, bool) { return false, partition != 1 })
	assert.Empty(t, preferred, "without a known primary in the rack the sends spread over every partition")
	assert.False(t, everyKnown)

	preferred, everyKnown = preferredPartitions(2, func(partition uint32) (bool, bool) { return partition == 1, true })
	assert.Equal(t, []uint32{1}, preferred)
	assert.True(t, everyKnown)
}

func TestParseNodeRacks_ReadsAscendingNodesAndRefusesAMalformedReply(t *testing.T) {
	nodes, err := parseNodeRacks(nodeRacksBody(map[uint8]string{0: "zone-b", 2: testRack}))
	require.NoError(t, err)
	assert.Equal(t, map[uint8]string{0: "zone-b", 2: testRack}, nodes)

	_, err = parseNodeRacks([]byte{2, 1, 0, 1, 0})
	require.ErrorIs(t, err, ierror.ErrInvalidFormat, "node ids must ascend")
	_, err = parseNodeRacks([]byte{1, 1, 3, 'a'})
	require.ErrorIs(t, err, ierror.ErrInvalidFormat)
	_, err = parseNodeRacks([]byte{0, 9})
	require.ErrorIs(t, err, ierror.ErrInvalidFormat)
}

// A balanced send of a client with a rack cycles over the partitions whose
// primary is in its rack and those whose primary it has not seen, on the
// cursor that every balanced send of the topic shares.
func TestBalancedSend_PrefersThePartitionsWhosePrimaryIsInTheRack(t *testing.T) {
	client, _ := newPipeClient(t)
	client.config.clientRack = testRack
	require.True(t, client.racks.claimNodes(time.Now()))
	client.racks.setNodes(map[uint8]string{0: "zone-b", 1: testRack, 2: "zone-b"})
	key := testTopicKey(t)
	topic := []byte(key.stream + key.topic)
	for partition, primary := range map[uint32]uint8{0: 1, 1: 2, 2: 1} {
		query := routeQuery(topic, partition)
		_, err := client.acceptLookup(client.sessionFence, string(query), query,
			iggcon.PartitionRoute{Incarnation: 17, PartitionsCount: 4, PrimaryReplica: primary}, 0)
		require.NoError(t, err)
	}
	streamId, topicId, _ := groupConsumer(t)
	picks := func(count int) []uint32 {
		var partitions []uint32
		for range count {
			resolved, err := client.resolvePartitioning(context.Background(), streamId, topicId, iggcon.None(), nil)
			require.NoError(t, err)
			partitions = append(partitions, binary.LittleEndian.Uint32(resolved.Value))
		}
		return partitions
	}

	assert.Equal(t, []uint32{0, 2, 3, 0}, picks(4), "partition 3 has no primary yet, so a send learns it")

	client.config.clientRack = "zone-c"
	assert.Equal(t, []uint32{0, 1, 2, 3}, picks(4), "without a primary in the rack the sends spread over every partition")
}

// rackFixture is a cluster of node 0 in zone-b, which leads the metadata,
// node 1 in zone-a and node 2 in zone-b, which is the primary of every
// partition. Each partition below four is in sync on nodes 2, 1 and 0,
// except partition 3, which is in sync on node 2 only.
type rackFixture struct {
	*primaryPollFixture
	streamId, topicId iggcon.Identifier
	// consumer reads without a group, group is the consumer group that the
	// client joined.
	consumer, group iggcon.Consumer
	// nodeRacksStatus and partitionsStatus, when not zero, are the status that
	// the metadata primary refuses the rack lookups with.
	nodeRacksStatus, partitionsStatus atomic.Uint32
	// silentMetadata makes the metadata primary hold the answer to each rack
	// lookup until the test ends.
	silentMetadata atomic.Bool
	released       chan struct{}
}

func newRackFixture(t *testing.T, replica func(read request) []byte) *rackFixture {
	t.Helper()
	fixture := &rackFixture{released: make(chan struct{})}
	fixture.streamId, fixture.topicId, fixture.group = groupConsumer(t)
	fixture.consumer = iggcon.NewSingleConsumer(numericIdentifier(t, 3))
	fixture.primaryPollFixture = newPrimaryPollFixture(t, func(primary, _ int, read request) ([]byte, bool) {
		if read.operation() == vsr.OperationSendMessages {
			return replyFrame(vsr.OperationSendMessages, zeroConfirmations()), true
		}
		switch command.Code(read.code()) {
		case command.FetchMessagesFromReplicaCode:
			if primary != 0 {
				t.Errorf("a read from a replica reached node %d", primary+1)
			}
			return replica(read), true
		case command.FetchMessagesCode:
			if primary != 1 {
				t.Errorf("a read from a primary reached node %d", primary+1)
			}
			return replyFrame(vsr.OperationNonReplicated, fetchSectionsOf(t, read)), true
		default:
			return nil, false
		}
	}, func(_ int, read request) ([]byte, bool) {
		switch command.Code(read.code()) {
		case command.GetPartitionRouteCode:
			return routeReply(t, read, 2), true
		case command.GetNodeRacksCode:
			if fixture.silentMetadata.Load() {
				fixture.hold()
			}
			if status := fixture.nodeRacksStatus.Load(); status != 0 {
				return statusReplyFrame(vsr.OperationNonReplicated, status, nil), true
			}
			return replyFrame(vsr.OperationNonReplicated,
				nodeRacksBody(map[uint8]string{0: "zone-b", 1: testRack, 2: "zone-b"})), true
		case command.GetPartitionsCode:
			if fixture.silentMetadata.Load() {
				fixture.hold()
			}
			if status := fixture.partitionsStatus.Load(); status != 0 {
				return statusReplyFrame(vsr.OperationNonReplicated, status, nil), true
			}
			body := binary.LittleEndian.AppendUint32([]byte{0}, 4)
			for partition := range uint32(4) {
				inSync := []uint8{2, 1, 0}
				if partition == 3 {
					inSync = []uint8{2}
				}
				body = append(body, partitionDetailsBody(partition, []uint8{0, 1, 2}, inSync)...)
			}
			return replyFrame(vsr.OperationNonReplicated, body), true
		default:
			return nil, false
		}
	})
	// Before the cleanups of the listeners, which would wait for a held lookup.
	t.Cleanup(func() { close(fixture.released) })
	fixture.client.config.clientRack = testRack
	awaitReplicaLinks(t, fixture.primaryPollFixture)
	require.NoError(t, fixture.client.JoinConsumerGroup(context.Background(), fixture.streamId, fixture.topicId, fixture.group.Id))
	return fixture
}

// hold waits until the test ends, bounded so that a client which waits for
// the answer fails the test instead of hanging it.
func (f *rackFixture) hold() {
	select {
	case <-f.released:
	case <-time.After(5 * time.Second):
	}
}

func (f *rackFixture) fetch(t *testing.T, strategy iggcon.PollingStrategy, autoCommit bool, partitions ...uint32) []iggcon.FetchMessagesSection {
	t.Helper()
	return f.fetchAs(t, f.consumer, strategy, autoCommit, partitions...)
}

func (f *rackFixture) fetchAs(t *testing.T, consumer iggcon.Consumer, strategy iggcon.PollingStrategy, autoCommit bool, partitions ...uint32) []iggcon.FetchMessagesSection {
	t.Helper()
	targets := make([]iggcon.FetchMessagesTarget, 0, len(partitions))
	for _, partition := range partitions {
		targets = append(targets, iggcon.FetchMessagesTarget{PartitionId: partition, Strategy: strategy})
	}
	sections, err := f.client.FetchMessages(context.Background(), f.streamId, f.topicId, consumer, targets, 10,
		autoCommit, deferredOptions(0, 2*time.Second))
	require.NoError(t, err)
	return sections
}

// requests counts the requests of code that node received.
func (f *rackFixture) requests(node int, code command.Code) int {
	if node == 0 {
		return requestCount(f.coordinator.recorded(), code)
	}
	return requestCount(f.primaries[node-1].recorded(), code)
}

// paused reports whether the reads skip node as a replica now.
func (f *rackFixture) paused(node uint8) bool {
	f.client.racks.mtx.Lock()
	defer f.client.racks.mtx.Unlock()
	return time.Now().Before(f.client.racks.pausedNodes[node])
}

func (f *rackFixture) routeLookups() int {
	return f.requests(0, command.GetPartitionRouteCode) + f.requests(1, command.GetPartitionRouteCode) +
		f.requests(2, command.GetPartitionRouteCode)
}

func nodeRacksBody(nodes map[uint8]string) []byte {
	body := []byte{byte(len(nodes))}
	for node := range uint8(255) {
		if rack, found := nodes[node]; found {
			body = append(body, node, byte(len(rack)))
			body = append(body, rack...)
		}
	}
	return body
}

// fetchSectionsOf answers every target of a fetch with an empty section.
func fetchSectionsOf(t *testing.T, read request) []byte {
	t.Helper()
	count := binary.LittleEndian.Uint32(read.payload[fetchTargetsAt-4:])
	require.Len(t, read.payload, fetchTargetsAt+int(count)*fetchTargetSize)
	sections := make([]fetchSection, 0, count)
	for offset := fetchTargetsAt; offset < len(read.payload); offset += fetchTargetSize {
		sections = append(sections, fetchSection{partition: binary.LittleEndian.Uint32(read.payload[offset:])})
	}
	return fetchBody(sections...)
}

func TestReadinessGroups_GroupByPrimaryAndTheNodeThatReads(t *testing.T) {
	fixture := newRackFixture(t, nil)

	groups, err := fixture.client.ReadinessGroups(context.Background(), fixture.streamId, fixture.topicId, []uint32{3, 0, 1, 2})

	require.NoError(t, err)
	assert.Equal(t, [][]uint32{{0, 1, 2}, {3}}, groups, "partition 3 has no replica in the rack, so it reads from its primary")
	assert.Equal(t, 1, fixture.requests(0, command.GetNodeRacksCode))
	assert.Equal(t, 1, fixture.requests(0, command.GetPartitionsCode))
}

// A fetch that stores no offset and reads no stored one goes to the replica
// in the rack of the client, as a FetchMessagesFromReplica with the body of
// the fetch, and nothing reaches the primary.
func TestFetchMessages_ReadsFromTheReplicaInTheRack(t *testing.T) {
	fixture := newRackFixture(t, func(read request) []byte {
		return replyFrame(vsr.OperationNonReplicated, fetchSectionsOf(t, read))
	})

	sections := fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0, 1)

	require.Len(t, sections, 2)
	assert.NoError(t, sections[0].Err)
	assert.Equal(t, 1, fixture.requests(1, command.FetchMessagesFromReplicaCode))
	assert.Zero(t, fixture.requests(2, command.FetchMessagesCode))
	read := fixture.primaries[0].recorded()
	fetch := read[len(read)-1]
	assert.Equal(t, uint32(2), binary.LittleEndian.Uint32(fetch.payload[fetchTargetsAt-4:]))
	assert.Equal(t, uint64(5), binary.LittleEndian.Uint64(fetch.payload[fetchTargetsAt+partitionIdSize+1:]))
}

// A fetch that commits, or that reads from the stored offset, needs the
// primary, and so does one whose targets read on different nodes. So does a
// fetch of a consumer group, also from an offset without a commit, because
// only the primary holds the ownership of the group. A replica refuses it,
// and that refusal must not pause the replica.
func TestFetchMessages_KeepsProgressGroupAndMixedFetchesOnThePrimary(t *testing.T) {
	fixture := newRackFixture(t, func(read request) []byte {
		t.Error("the fetch must not reach the replica")
		return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.InvalidCommandCode), nil)
	})

	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), true, 0)
	fixture.fetch(t, iggcon.NextPollingStrategy(), false, 0)
	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0, 3)
	fixture.fetchAs(t, fixture.group, iggcon.OffsetPollingStrategy(5), false, 0, 1)

	assert.Equal(t, 4, fixture.requests(2, command.FetchMessagesCode))
	assert.Zero(t, fixture.requests(1, command.FetchMessagesFromReplicaCode))
	assert.False(t, fixture.paused(1))
}

// A replica that fails the whole read, or answers what does not decode, is
// paused, the same fetch goes to the primary, and the next fetches read from
// the primary until the pause ends.
func TestFetchMessages_FallsBackToThePrimaryAndPausesAFailedReplica(t *testing.T) {
	for name, reply := range map[string][]byte{
		"refused":   statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.InvalidCommandCode), nil),
		"malformed": replyFrame(vsr.OperationNonReplicated, []byte{1, 2, 3}),
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newRackFixture(t, func(request) []byte { return reply })

			sections := fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0, 1)
			require.Len(t, sections, 2)
			fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0, 1)

			assert.Equal(t, 1, fixture.requests(1, command.FetchMessagesFromReplicaCode), "the replica is asked once")
			assert.Equal(t, 2, fixture.requests(2, command.FetchMessagesCode))
			assert.True(t, fixture.paused(1))
		})
	}
}

// A replica that refuses the session says nothing of the node. The same
// fetch goes to the primary under the same session, and the replica is not
// paused.
func TestFetchMessages_FallsBackWithoutAPauseWhenTheReplicaRefusesTheSession(t *testing.T) {
	for name, status := range map[string]ierror.Code{
		"detached link": ierror.UnauthenticatedCode,
		"stale client":  ierror.StaleClientCode,
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newRackFixture(t, func(request) []byte {
				return statusReplyFrame(vsr.OperationNonReplicated, uint32(status), nil)
			})
			fixture.client.mtx.Lock()
			fence := fixture.client.sessionFence
			fixture.client.mtx.Unlock()

			sections := fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0, 1)

			require.Len(t, sections, 2)
			assert.Equal(t, 1, fixture.requests(1, command.FetchMessagesFromReplicaCode))
			assert.Equal(t, 1, fixture.requests(2, command.FetchMessagesCode))
			assert.False(t, fixture.paused(1))
			fixture.client.mtx.Lock()
			defer fixture.client.mtx.Unlock()
			assert.Equal(t, fence, fixture.client.sessionFence, "the session stays")
		})
	}
}

// A replica whose link is down is paused at once, and the fetch reads from
// the primary instead of waiting for the link to come back.
func TestFetchMessages_PausesAReplicaWhoseLinkIsDownWithoutWaiting(t *testing.T) {
	fixture := newRackFixture(t, func(read request) []byte {
		return replyFrame(vsr.OperationNonReplicated, fetchSectionsOf(t, read))
	})
	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)
	require.Equal(t, 1, fixture.requests(1, command.FetchMessagesFromReplicaCode))
	require.NoError(t, fixture.primaries[0].listener.Close())
	fixture.client.links.replica(1).close(ierror.ErrTransientNotCommitted)

	started := time.Now()
	sections := fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)

	require.Len(t, sections, 1)
	assert.Less(t, time.Since(started), time.Second, "the fetch has two seconds and spends none on the link")
	assert.Equal(t, 1, fixture.requests(1, command.FetchMessagesFromReplicaCode))
	assert.Equal(t, 1, fixture.requests(2, command.FetchMessagesCode))
	assert.True(t, fixture.paused(1))
}

// A replica that takes a read and never answers is paused, because the read
// started with the reply margin left and so reached it. The next fetches read
// from the primary instead of waiting out their deadline on the replica.
func TestFetchMessages_PausesAReplicaThatTakesAReadAndNeverAnswers(t *testing.T) {
	var fixture *rackFixture
	fixture = newRackFixture(t, func(request) []byte {
		fixture.hold()
		return nil
	})

	_, err := fixture.client.FetchMessages(context.Background(), fixture.streamId, fixture.topicId, fixture.consumer,
		[]iggcon.FetchMessagesTarget{{PartitionId: 0, Strategy: iggcon.OffsetPollingStrategy(5)}}, 10, false,
		deferredOptions(0, 1500*time.Millisecond))
	require.Error(t, err, "the replica held the read until its deadline")
	assert.True(t, fixture.paused(1))

	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)
	assert.Equal(t, 1, fixture.requests(1, command.FetchMessagesFromReplicaCode))
	assert.Equal(t, 1, fixture.requests(2, command.FetchMessagesCode))
}

// A replica that refuses the user or the topic of a read pauses only the
// partitions of that read, because their primary answers the same way. The
// replica still serves its other partitions in the rack.
func TestFetchMessages_ATopicRefusalPausesOnlyThePartitionsOfTheRead(t *testing.T) {
	for name, status := range map[string]ierror.Code{
		"unauthorized":   ierror.UnauthorizedCode,
		"missing stream": ierror.StreamIdNotFoundCode,
		"missing topic":  ierror.TopicNameNotFoundCode,
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newRackFixture(t, func(read request) []byte {
				if binary.LittleEndian.Uint32(read.payload[fetchTargetsAt:]) == 0 {
					return statusReplyFrame(vsr.OperationNonReplicated, uint32(status), nil)
				}
				return replyFrame(vsr.OperationNonReplicated, fetchSectionsOf(t, read))
			})

			fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)
			fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)
			fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 1)

			assert.False(t, fixture.paused(1))
			assert.Equal(t, 2, fixture.requests(1, command.FetchMessagesFromReplicaCode), "partition 1 still reads from the replica")
			assert.Equal(t, 2, fixture.requests(2, command.FetchMessagesCode), "partition 0 reads from its primary")
		})
	}
}

// A failed lookup keeps the racks and the in-sync replicas that the client
// knew, so the reads stay in the rack, and the next lookup comes after
// racksRetry instead of a whole racksTTL.
func TestFetchMessages_AFailedRackLookupKeepsTheLastRacks(t *testing.T) {
	fixture := newRackFixture(t, func(read request) []byte {
		return replyFrame(vsr.OperationNonReplicated, fetchSectionsOf(t, read))
	})
	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)
	fixture.nodeRacksStatus.Store(uint32(ierror.InvalidCommandCode))
	fixture.partitionsStatus.Store(uint32(ierror.InvalidCommandCode))
	fixture.expireRacks(t)

	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)

	assert.Equal(t, 2, fixture.requests(0, command.GetNodeRacksCode))
	assert.Equal(t, 2, fixture.requests(0, command.GetPartitionsCode))
	assert.Equal(t, 2, fixture.requests(1, command.FetchMessagesFromReplicaCode), "the reads stay on the replica")
	assert.Zero(t, fixture.requests(2, command.FetchMessagesCode))
	later := time.Now().Add(racksRetry)
	assert.True(t, fixture.client.racks.claimNodes(later), "the racks of the nodes are looked up again soon")
	assert.True(t, fixture.client.racks.claimTopic(testTopicKey(t), later), "the in-sync replicas are looked up again soon")
}

// A topic whose partitions the user may not list keeps the reads on the
// primaries, so the client says why at warn level, and it does not ask again
// before racksTTL.
func TestFetchMessages_WarnsWhenTheUserMayNotListTheInSyncReplicas(t *testing.T) {
	fixture := newRackFixture(t, func(read request) []byte {
		return replyFrame(vsr.OperationNonReplicated, fetchSectionsOf(t, read))
	})
	logs := &recordedLogs{}
	fixture.client.logger = slog.New(logs)
	fixture.partitionsStatus.Store(uint32(ierror.UnauthorizedCode))

	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)

	assert.Equal(t, 1, fixture.requests(2, command.FetchMessagesCode))
	require.Eventually(t, func() bool { return logs.has(slog.LevelWarn, "client_rack") }, managedLinkTestBudget, managedLinkPoll)
	assert.False(t, fixture.client.racks.claimTopic(testTopicKey(t), time.Now().Add(racksTTL/2)))
}

// A client whose rack no node has reads every partition from its primary, so
// it never lists the in-sync replicas of a topic.
func TestFetchMessages_SkipsTheInSyncReplicasForARackThatNoNodeHas(t *testing.T) {
	fixture := newRackFixture(t, nil)
	fixture.client.config.clientRack = "zone-x"

	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)

	assert.Equal(t, 1, fixture.requests(0, command.GetNodeRacksCode))
	assert.Zero(t, fixture.requests(0, command.GetPartitionsCode))
	assert.Equal(t, 1, fixture.requests(2, command.FetchMessagesCode))
}

// A silent metadata primary delays a fetch or a balanced send by at most
// racksRefreshBudget, after which it goes on with the last known racks, here
// none, and never past its own context.
func TestRackLookups_WaitAtMostTheirBudgetForASilentMetadataPrimary(t *testing.T) {
	silent := func(t *testing.T) *rackFixture {
		t.Helper()
		fixture := newRackFixture(t, func(request) []byte {
			t.Error("without the racks the fetch must not reach the replica")
			return nil
		})
		key := testTopicKey(t)
		_, err := fixture.client.partitionRoutes(context.Background(), []byte(key.stream+key.topic), []uint32{0, 1})
		require.NoError(t, err)
		fixture.silentMetadata.Store(true)
		return fixture
	}
	t.Run("fetch", func(t *testing.T) {
		fixture := silent(t)
		started := time.Now()

		fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)

		assert.Less(t, time.Since(started), racksRefreshBudget+time.Second/2)
		assert.Equal(t, 1, fixture.requests(2, command.FetchMessagesCode))
	})
	t.Run("balanced send", func(t *testing.T) {
		fixture := silent(t)
		started := time.Now()

		_, err := fixture.client.resolvePartitioning(context.Background(), fixture.streamId, fixture.topicId, iggcon.None(), nil)

		require.NoError(t, err)
		assert.Less(t, time.Since(started), racksRefreshBudget+time.Second/2)
	})
	t.Run("caller context", func(t *testing.T) {
		fixture := silent(t)
		ctx, cancel := context.WithTimeout(context.Background(), racksRefreshBudget/10)
		defer cancel()
		started := time.Now()

		fixture.client.refreshRacks(ctx, testTopicKey(t))

		assert.Less(t, time.Since(started), racksRefreshBudget/2)
	})
}

// A balanced send counts a primary that it has not seen serve its partition
// for racksTTL as unknown, so the sends go there again and learn whether the
// partition moved into the rack. A reply of the primary to a request of that
// partition confirms the route again.
func TestBalancedSend_RelearnsAPrimaryUnconfirmedForTheRacksTTL(t *testing.T) {
	fixture := newRackFixture(t, nil)
	stream := fixture.streamId
	topic := fixture.topicId
	key := testTopicKey(t)
	query := routeQuery([]byte(key.stream+key.topic), 1)
	_, err := fixture.client.SendBinaryRequest(context.Background(), uint32(command.SendMessagesCode),
		rawSendPayload(t, stream, topic, iggcon.PartitionId(1)))
	require.NoError(t, err)
	primaryOf := func() (uint8, bool) {
		fixture.client.mtx.Lock()
		fence := fixture.client.sessionFence
		fixture.client.mtx.Unlock()
		return fixture.client.polls.confirmedPrimary(query, fence, fixture.client.metadataWatermark.Load(), time.Now())
	}
	primary, known := primaryOf()
	require.True(t, known)
	assert.Equal(t, uint8(2), primary)

	fixture.ageRoute(t, query, racksTTL+time.Second)
	_, known = primaryOf()
	assert.False(t, known, "a primary unconfirmed for racksTTL is unknown")

	_, err = fixture.client.SendBinaryRequest(context.Background(), uint32(command.SendMessagesCode),
		rawSendPayload(t, stream, topic, iggcon.PartitionId(1)))
	require.NoError(t, err)
	_, known = primaryOf()
	assert.True(t, known, "the reply of the primary confirms the route")
}

// A primary whose route NotPrimary invalidated, or whose route the metadata
// that the session saw since then left behind, counts as unknown within
// racksTTL too, so the sends go to its partition again and learn whether the
// partition moved into the rack.
func TestBalancedSend_CountsAnInvalidatedPrimaryAsUnknown(t *testing.T) {
	client, _ := newPipeClient(t)
	client.config.clientRack = testRack
	require.True(t, client.racks.claimNodes(time.Now()))
	client.racks.setNodes(map[uint8]string{0: "zone-b", 1: testRack, 2: "zone-b"})
	key := testTopicKey(t)
	topic := []byte(key.stream + key.topic)
	var remote pollRoute
	// Partition 3 has no route, so the set is not kept and each send computes it.
	for partition, primary := range map[uint32]uint8{0: 1, 1: 2, 2: 1} {
		query := routeQuery(topic, partition)
		route, err := client.acceptLookup(client.sessionFence, string(query), query,
			iggcon.PartitionRoute{Incarnation: 17, PartitionsCount: 4, PrimaryReplica: primary}, 0)
		require.NoError(t, err)
		if partition == 1 {
			remote = route
		}
	}
	ctx := context.Background()
	require.Equal(t, []uint32{0, 2, 3}, client.balancedPartitions(ctx, key, 4))

	client.polls.invalidate(remote, true)
	assert.Equal(t, []uint32{0, 1, 2, 3}, client.balancedPartitions(ctx, key, 4),
		"a primary that refused with NotPrimary is unknown")

	client.metadataWatermark.Store(1)
	assert.Empty(t, client.balancedPartitions(ctx, key, 4),
		"routes older than the metadata of the session name no primary in the rack, so the sends spread")
}

// The primaries of the cached routes of one topic come under one lock from
// one query, also those of stale routes, and none without a route for every
// partition.
func TestPollRouter_CachedPrimariesReadsEachPartitionOfATopicFromOneQuery(t *testing.T) {
	client, _ := newPipeClient(t)
	key := testTopicKey(t)
	topic := []byte(key.stream + key.topic)
	var stale pollRoute
	for partition, primary := range map[uint32]uint8{0: 1, 1: 2, 2: 0} {
		query := routeQuery(topic, partition)
		route, err := client.acceptLookup(client.sessionFence, string(query), query,
			iggcon.PartitionRoute{Incarnation: 17, PartitionsCount: 4, PrimaryReplica: primary}, 0)
		require.NoError(t, err)
		if partition == 1 {
			stale = route
		}
	}
	client.polls.invalidate(stale, true)
	partitions := []uint32{2, 0, 1}
	primaries := make([]uint8, len(partitions))

	require.True(t, client.polls.cachedPrimaries(topic, partitions, primaries))
	assert.Equal(t, []uint8{0, 1, 2}, primaries, "a stale route still names its primary")
	assert.False(t, client.polls.cachedPrimaries(topic, []uint32{0, 3}, make([]uint8, 2)), "partition 3 has no route")
	if !raceEnabled {
		allocs := testing.AllocsPerRun(100, func() { client.polls.cachedPrimaries(topic, partitions, primaries) })
		assert.LessOrEqual(t, allocs, 1.0, "one query serves every partition")
	}
}

// The destinations of a topic move when the racks of the nodes or the
// in-sync replicas of the topic change, or when a fetch finds its partitions
// on more than one node, and stay through a lookup that changes nothing.
func TestRackCache_MovesTheDestinationsOnlyWhenAReadingNodeMayChange(t *testing.T) {
	racks := testRacks(t)
	key := testTopicKey(t)
	other := topicKey{stream: key.stream, topic: "other"}
	nodes := map[uint8]string{0: "zone-b", 1: testRack, 2: testRack, 3: "zone-c"}
	inSync := func(partition1 []uint8) map[uint32][]uint8 {
		return map[uint32][]uint8{0: {0, 1, 2, 3}, 1: partition1, 2: {0, 1, 2, 3}, 3: {0, 1, 2, 3}}
	}
	initial := racks.destinations(key)
	initialOther := racks.destinations(other)

	racks.setNodes(maps.Clone(nodes))
	racks.setTopic(key, inSync([]uint8{0, 1, 2, 3}))
	assert.Equal(t, initial, racks.destinations(key), "an identical lookup moves nothing")

	racks.setTopic(key, inSync([]uint8{0, 2, 3}))
	changed := racks.destinations(key)
	assert.NotEqual(t, initial, changed, "partition 1 left an in-sync replica in the rack")
	assert.Equal(t, initialOther, racks.destinations(other), "the in-sync replicas of another topic did not change")

	racks.moveDestinations(key)
	split := racks.destinations(key)
	assert.NotEqual(t, changed, split, "a fetch found its partitions on more than one node")

	nodes[3] = testRack
	racks.setNodes(nodes)
	assert.NotEqual(t, split, racks.destinations(key), "node 3 moved into the rack")
	assert.NotEqual(t, initialOther, racks.destinations(other), "the racks of the nodes move every topic")
}

// A fetch whose partitions read on more than one node moves the destinations
// of its topic, as a pause that starts or ends does to the partitions of a
// group, and one whose partitions read on one node does not.
func TestFetchMessages_AFetchOnMoreThanOneNodeMovesTheDestinations(t *testing.T) {
	fixture := newRackFixture(t, func(read request) []byte {
		return replyFrame(vsr.OperationNonReplicated, fetchSectionsOf(t, read))
	})
	_, err := fixture.client.ReadinessGroups(context.Background(), fixture.streamId, fixture.topicId, []uint32{0, 1, 2, 3})
	require.NoError(t, err)
	generation := fixture.client.DestinationsGeneration(fixture.streamId, fixture.topicId)

	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0, 1)
	assert.Equal(t, generation, fixture.client.DestinationsGeneration(fixture.streamId, fixture.topicId))

	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0, 3)
	assert.NotEqual(t, generation, fixture.client.DestinationsGeneration(fixture.streamId, fixture.topicId),
		"partition 3 reads from its primary and partition 0 from the replica")
}

func TestTopicKey_LogsItsIdentifiersAsTheCallerSpelledThem(t *testing.T) {
	named, err := iggcon.NewIdentifier("orders")
	require.NoError(t, err)

	value := newTopicKey(numericIdentifier(t, 7), named).LogValue()

	assert.Equal(t, "[stream=7 topic=orders]", value.String())
}

// expireRacks makes the cached racks and in-sync replicas due for a lookup.
func (f *rackFixture) expireRacks(t *testing.T) {
	t.Helper()
	racks := &f.client.racks
	racks.mtx.Lock()
	defer racks.mtx.Unlock()
	past := time.Now().Add(-time.Second)
	racks.nodesDue = past
	racks.topicLocked(testTopicKey(t)).inSyncDue = past
}

// ageRoute makes the cached route of query look confirmed age ago.
func (f *rackFixture) ageRoute(t *testing.T, query []byte, age time.Duration) {
	t.Helper()
	polls := &f.client.polls
	polls.mu.Lock()
	defer polls.mu.Unlock()
	route, cached := polls.routes[string(query)]
	require.True(t, cached)
	route.confirmed = time.Now().Add(-age)
	polls.routes[string(query)] = route
}

// recordedLogs keeps the level and the message of each record that a client
// logs.
type recordedLogs struct {
	mtx     sync.Mutex
	records []slog.Record
}

func (r *recordedLogs) Enabled(context.Context, slog.Level) bool { return true }
func (r *recordedLogs) Handle(_ context.Context, record slog.Record) error {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	r.records = append(r.records, record)
	return nil
}
func (r *recordedLogs) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *recordedLogs) WithGroup(string) slog.Handler      { return r }

// has reports whether a record at level names text in its message.
func (r *recordedLogs) has(level slog.Level, text string) bool {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	return slices.ContainsFunc(r.records, func(record slog.Record) bool {
		return record.Level == level && strings.Contains(record.Message, text)
	})
}

// The read from a replica and its fallback to the primary hold one deferred
// slot. A call that waits for a slot meanwhile cannot take it from the
// fallback, which would then wait until its deadline.
func TestFetchMessages_TheFallbackKeepsTheSlotOfTheReadFromTheReplica(t *testing.T) {
	reached, release := make(chan struct{}, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	fixture := newRackFixture(t, func(request) []byte {
		reached <- struct{}{}
		<-release
		return statusReplyFrame(vsr.OperationNonReplicated, uint32(ierror.InvalidCommandCode), nil)
	})
	client := fixture.client
	for range cap(client.deferred) - 1 {
		client.deferred <- struct{}{}
	}
	fetched := make(chan error, 1)
	go func() {
		_, err := client.FetchMessages(context.Background(), fixture.streamId, fixture.topicId, fixture.consumer,
			[]iggcon.FetchMessagesTarget{{PartitionId: 0, Strategy: iggcon.OffsetPollingStrategy(5)}}, 10, false,
			deferredOptions(0, 2*time.Second))
		fetched <- err
	}()
	select {
	case <-reached:
	case <-time.After(managedLinkTestBudget):
		t.Fatal("the fetch did not reach the replica")
	}
	waited := make(chan struct{})
	go func() {
		client.deferred <- struct{}{}
		close(waited)
	}()
	// Lets the waiter queue on the full slots before the replica fails.
	time.Sleep(50 * time.Millisecond)
	unblock()

	require.NoError(t, <-fetched)
	<-waited
	for range cap(client.deferred) {
		<-client.deferred
	}
	assert.Equal(t, 1, fixture.requests(2, command.FetchMessagesCode))
}

// A fetch that waits for a deferred slot while its caller logs out and signs
// in as another user ends with the error of its sign-in, and its read never
// goes out under the session of that user.
func TestFetchMessages_ARackReadEndsWhenItsCallerSignsInAgainWhileItWaits(t *testing.T) {
	fixture := newRackFixture(t, func(read request) []byte {
		return replyFrame(vsr.OperationNonReplicated, fetchSectionsOf(t, read))
	})
	client := fixture.client
	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)
	require.Equal(t, 1, fixture.requests(1, command.FetchMessagesFromReplicaCode))
	for range cap(client.deferred) {
		client.deferred <- struct{}{}
	}
	callCtx, cancel := client.DeferredContext(context.Background(), 5*time.Second)
	defer cancel()
	type fetched struct {
		sections []iggcon.FetchMessagesSection
		err      error
	}
	result := make(chan fetched, 1)
	go func() {
		// A target with its incarnation looks no route up, so the fetch waits
		// for a slot first.
		strategy := iggcon.OffsetPollingStrategy(5).WithContext(iggcon.PartitionContext{Incarnation: 17})
		sections, err := client.FetchMessages(callCtx, fixture.streamId, fixture.topicId, fixture.consumer,
			[]iggcon.FetchMessagesTarget{{PartitionId: 0, Strategy: strategy}}, 10, false, deferredOptions(0, 5*time.Second))
		result <- fetched{sections: sections, err: err}
	}()

	require.NoError(t, client.LogoutUser(context.Background()))
	_, err := client.LoginUser(context.Background(), "other", "password")
	require.NoError(t, err)
	// The new session has its links and the route, so only the call keeps
	// the read off the replica.
	awaitReplicaLinks(t, fixture.primaryPollFixture)
	key := testTopicKey(t)
	_, err = client.partitionRoutes(context.Background(), []byte(key.stream+key.topic), []uint32{0})
	require.NoError(t, err)
	for range cap(client.deferred) {
		<-client.deferred
	}

	select {
	case outcome := <-result:
		require.ErrorIs(t, outcome.err, ierror.ErrUnauthenticated)
		assert.Nil(t, outcome.sections)
	case <-time.After(managedLinkTestBudget):
		t.Fatal("the fetch did not end")
	}
	assert.Equal(t, 1, fixture.requests(1, command.FetchMessagesFromReplicaCode))
	assert.Zero(t, fixture.requests(2, command.FetchMessagesCode))
}

// A section that the replica refuses pauses only its partition, and its
// route stays, because its primary did not move.
func TestFetchMessages_ARefusedSectionPausesOnlyItsPartition(t *testing.T) {
	fixture := newRackFixture(t, func(read request) []byte {
		return replyFrame(vsr.OperationNonReplicated, fetchBody(fetchSection{partition: 0},
			fetchSection{partition: 1, status: ierror.NotPrimaryCode}))
	})

	sections := fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0, 1)
	require.Len(t, sections, 2)
	assert.ErrorIs(t, sections[1].Err, ierror.ErrNotPrimary)
	lookups := fixture.routeLookups()

	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0)
	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 1)

	assert.Equal(t, 2, fixture.requests(1, command.FetchMessagesFromReplicaCode), "partition 0 still reads from the replica")
	assert.Equal(t, 1, fixture.requests(2, command.FetchMessagesCode), "partition 1 reads from its primary")
	assert.Equal(t, lookups, fixture.routeLookups(), "no route was looked up again")
}

// An empty rack set in code is refused before the client dials, because only
// a client without the option has no rack.
func TestConnect_RefusesAnEmptyClientRack(t *testing.T) {
	for _, rack := range []string{"", "   "} {
		client := NewIggyTcpClient(nil, WithServerAddress("invalid"), WithClientRack(rack))
		require.ErrorIs(t, client.Connect(context.Background()), ierror.ErrInvalidConfiguration)
		require.NoError(t, client.Close())
	}

	assert.NoError(t, NewIggyTcpClient(nil, WithClientRack(testRack)).ConfigErr())
	assert.NoError(t, NewIggyTcpClient(nil).ConfigErr())
}
