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
	"sync"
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
			resolved, err := client.resolvePartitioning(context.Background(), streamId, topicId, iggcon.None())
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
	consumer          iggcon.Consumer
}

func newRackFixture(t *testing.T, replica func(read request) []byte) *rackFixture {
	t.Helper()
	fixture := &rackFixture{}
	fixture.streamId, fixture.topicId, fixture.consumer = groupConsumer(t)
	fixture.primaryPollFixture = newPrimaryPollFixture(t, func(primary, _ int, read request) ([]byte, bool) {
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
			return replyFrame(vsr.OperationNonReplicated,
				nodeRacksBody(map[uint8]string{0: "zone-b", 1: testRack, 2: "zone-b"})), true
		case command.GetPartitionsCode:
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
	fixture.client.config.clientRack = testRack
	awaitReplicaLinks(t, fixture.primaryPollFixture)
	require.NoError(t, fixture.client.JoinConsumerGroup(context.Background(), fixture.streamId, fixture.topicId, fixture.consumer.Id))
	return fixture
}

func (f *rackFixture) fetch(t *testing.T, strategy iggcon.PollingStrategy, autoCommit bool, partitions ...uint32) []iggcon.FetchMessagesSection {
	t.Helper()
	targets := make([]iggcon.FetchMessagesTarget, 0, len(partitions))
	for _, partition := range partitions {
		targets = append(targets, iggcon.FetchMessagesTarget{PartitionId: partition, Strategy: strategy})
	}
	sections, err := f.client.FetchMessages(context.Background(), f.streamId, f.topicId, f.consumer, targets, 10,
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
// primary, and so does one whose targets read on different nodes.
func TestFetchMessages_KeepsProgressAndMixedFetchesOnThePrimary(t *testing.T) {
	fixture := newRackFixture(t, func(read request) []byte {
		t.Error("the fetch must not reach the replica")
		return replyFrame(vsr.OperationNonReplicated, fetchSectionsOf(t, read))
	})

	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), true, 0)
	fixture.fetch(t, iggcon.NextPollingStrategy(), false, 0)
	fixture.fetch(t, iggcon.OffsetPollingStrategy(5), false, 0, 3)

	assert.Equal(t, 3, fixture.requests(2, command.FetchMessagesCode))
	assert.Zero(t, fixture.requests(1, command.FetchMessagesFromReplicaCode))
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
