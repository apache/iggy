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
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"sync"
	"time"

	binaryserialization "github.com/apache/iggy/foreign/go/binary_serialization"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
)

const (
	// racksTTL is how long the racks of the nodes and the in-sync replicas
	// of a topic stay cached. A failed lookup also waits this long before
	// the next one.
	racksTTL = 30 * time.Second
	// replicaReadPause is how long a node that failed a read from a replica,
	// or a partition whose replica refused one, reads from its primary.
	replicaReadPause = 30 * time.Second
	// balancedPartitionsTTL is how long the partitions that a balanced send
	// prefers stay computed. A send learns the primary of its partition, so
	// the set follows the routes soon.
	balancedPartitionsTTL = time.Second
)

// readGroup is the primary of a partition and the node that reads it.
type readGroup struct {
	primary uint8
	reader  uint8
}

func (g readGroup) compare(other readGroup) int {
	return cmp.Or(cmp.Compare(g.primary, other.primary), cmp.Compare(g.reader, other.reader))
}

// readNodes is the node that reads each of partitions, whose routes are
// routes: the primary, or without a client rack always the primary.
func (c *IggyTcpClient) readNodes(ctx context.Context, key topicKey, partitions []uint32, routes []pollRoute) []uint8 {
	readers := make([]uint8, len(routes))
	for index, route := range routes {
		readers[index] = route.primary
	}
	rack := c.config.clientRack
	if rack == "" {
		return readers
	}
	c.refreshRacks(ctx, key)
	c.racks.readNodes(rack, key, partitions, readers, time.Now())
	return readers
}

// replicaFor is the replica in the rack of the client that reads every
// target of fetch, unless a target reads from its primary. A fetch that
// stores its offsets or reads a stored one needs the primaries, which alone
// hold them.
func (c *IggyTcpClient) replicaFor(ctx context.Context, fetch fetchRequest) (uint8, bool) {
	if !c.mayReadReplica(fetch) {
		return 0, false
	}
	rack := c.config.clientRack
	key := topicKeyOf(fetch.topic)
	c.refreshRacks(ctx, key)
	count := (len(fetch.body) - fetch.targets) / fetchTargetSize
	partitions := make([]uint32, 0, count)
	nodes := make([]uint8, 0, count)
	for offset := fetch.targets; offset < len(fetch.body); offset += fetchTargetSize {
		partition := binary.LittleEndian.Uint32(fetch.body[offset:])
		primary, cached := c.polls.cachedPrimary(routeQuery(fetch.topic, partition))
		if !cached {
			return 0, false
		}
		partitions = append(partitions, partition)
		nodes = append(nodes, primary)
	}
	primaries := append([]uint8(nil), nodes...)
	c.racks.readNodes(rack, key, partitions, nodes, time.Now())
	offPrimary := false
	for index, node := range nodes {
		if node != nodes[0] {
			return 0, false
		}
		offPrimary = offPrimary || node != primaries[index]
	}
	return nodes[0], offPrimary
}

// mayReadReplica reports whether fetch can go to a replica in the rack of the
// client. A fetch that stores its offsets or reads a stored one cannot.
func (c *IggyTcpClient) mayReadReplica(fetch fetchRequest) bool {
	return c.config.clientRack != "" && !isProgressFetch(fetch.body)
}

// fetchFromReplica sends fetch once as a FetchMessagesFromReplica to
// replica, under the deferred slot that the caller holds for the whole fetch.
// A section that the replica refuses pauses only its partition, whose route
// stays, because the primary did not move.
func (c *IggyTcpClient) fetchFromReplica(ctx context.Context, fetch fetchRequest, replica uint8) ([]byte, []iggcon.FetchMessagesSection, error) {
	if err := c.clientDown(); err != nil {
		return nil, nil, err
	}
	c.mtx.Lock()
	fence := c.sessionFence
	bound := c.session.Bound()
	c.mtx.Unlock()
	// Before the link, because a recovery of the session takes every link
	// down, and that says nothing of the replica.
	if !bound {
		return nil, nil, ierror.ErrUnauthenticated
	}
	link := c.links.replica(replica)
	if link == nil {
		return nil, nil, ierror.ErrTransientNotAccepted
	}
	if err := c.bindLink(ctx, link); err != nil {
		if isSessionError(err) {
			c.recoverSession(fence)
		}
		return nil, nil, err
	}
	frame := append(reserveHeader(nil), fetch.body...)
	attempt, err := newDeferredBudget(ctx, command.FetchMessagesFromReplicaCode, frame).attempt(ctx, frame)
	if err != nil {
		return nil, nil, err
	}
	defer attempt.release()
	// As on the primary path, a replica answers 58 until it applied the
	// metadata that the session saw.
	reply, err := c.readOnLink(ctx, link, command.FetchMessagesFromReplicaCode, attempt.data[vsr.HeaderSize:],
		&iggcon.PartitionContext{MetadataOp: c.metadataWatermark.Load()})
	if err != nil {
		// A StaleClient refusal closed only this link, and its next bind
		// decides, as for a route lookup.
		if isSessionError(err) && !errors.Is(err, ierror.ErrStaleClient) {
			c.recoverSession(fence)
		}
		return nil, nil, err
	}
	sections, err := binaryserialization.DeserializeFetchSections(reply, c.MessageCompression)
	if err != nil {
		return nil, nil, err
	}
	var refused []uint32
	for _, section := range sections {
		if section.Err != nil {
			refused = append(refused, section.PartitionId)
		}
	}
	if len(refused) > 0 {
		c.racks.pausePartitions(topicKeyOf(fetch.topic), refused, time.Now())
	}
	return reply, sections, nil
}

// replicaFailure is what a fetch does after its read from a replica failed.
type replicaFailure uint8

const (
	// replicaFailureEnds ends the fetch with the failure, which no primary
	// could serve either.
	replicaFailureEnds replicaFailure = iota
	// replicaFailureFallsBack reads from the primary, which recovers the
	// session or fails as any read does. The failure says nothing of the
	// replica.
	replicaFailureFallsBack
	// replicaFailurePauses reads from the primary and pauses the replica.
	replicaFailurePauses
)

// replicaFailureOf classifies err, the failure of a read from a replica that
// started under the session of fence.
func (c *IggyTcpClient) replicaFailureOf(ctx context.Context, fence uint64, err error) replicaFailure {
	if errors.Is(err, ierror.ErrClientShutdown) || errors.Is(err, ierror.ErrNotConnected) ||
		errors.Is(ctx.Err(), context.Canceled) || c.clientDown() != nil {
		return replicaFailureEnds
	}
	c.mtx.Lock()
	sessionChanged := c.sessionFence != fence
	c.mtx.Unlock()
	var detached *detachedLinkError
	// A call past its deadline, or with less than the reply margin left, ends
	// on the primary path without a request, so the failure says nothing of
	// the replica.
	if sessionChanged || replyMarginPassed(ctx) || isSessionError(err) || errors.As(err, &detached) {
		return replicaFailureFallsBack
	}
	return replicaFailurePauses
}

// replyMarginPassed reports whether the context is done, or its deadline
// leaves less than the reply margin that a deferred fetch needs. An attempt
// then stops before it sends a request, as deferredBudget.attempt does, so a
// failure under it says nothing of the node that received nothing.
func replyMarginPassed(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline.Add(-iggcon.MinDeferredPollReplyMargin))
}

// clientDown is the error of a client that is shut down or disconnected as a
// whole. It is nil while an automatic recovery replaces the session, which
// takes every link down for a while.
func (c *IggyTcpClient) clientDown() error {
	err := c.stopped()
	if err == nil || errors.Is(err, ierror.ErrClientShutdown) {
		return err
	}
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.recovery != nil && c.recovery.Err() == nil {
		return nil
	}
	return err
}

// balancedPartitions are the partitions of a topic of count that a balanced
// send prefers: those whose primary, as the client last saw it, is in the
// rack of the client, and those whose primary it has not seen yet. Empty
// without a rack, or when no primary that it saw is in the rack, so the
// sends spread over every partition.
func (c *IggyTcpClient) balancedPartitions(ctx context.Context, key topicKey, count uint32) []uint32 {
	rack := c.config.clientRack
	if rack == "" {
		return nil
	}
	c.refreshNodeRacks(ctx)
	query := routeQuery([]byte(key.stream+key.topic), 0)
	return c.racks.balancedPartitions(rack, key, count, time.Now(), func(partition uint32) (uint8, bool) {
		binary.LittleEndian.PutUint32(query[len(query)-partitionIdSize:], partition)
		return c.polls.cachedPrimary(query)
	})
}

// refreshRacks looks the racks of the nodes and the in-sync replicas of the
// topic up again once their cache expired. A failed lookup leaves them empty
// until the next expiry, so the reads meanwhile go to the primaries.
func (c *IggyTcpClient) refreshRacks(ctx context.Context, key topicKey) {
	c.refreshNodeRacks(ctx)
	if !c.racks.claimTopic(key, time.Now()) {
		return
	}
	lookup, cancel := c.detachedLookup(ctx)
	defer cancel()
	inSync, err := c.inSyncReplicas(lookup, key)
	if err != nil {
		c.logger.Debug("Failed to read the in-sync replicas of a topic", slog.Any("error", err))
	}
	c.racks.setTopic(key, inSync)
}

func (c *IggyTcpClient) refreshNodeRacks(ctx context.Context) {
	if !c.racks.claimNodes(time.Now()) {
		return
	}
	lookup, cancel := c.detachedLookup(ctx)
	defer cancel()
	reply, err := c.do(lookup, rawRequest{code: command.GetNodeRacksCode})
	var nodes map[uint8]string
	if err == nil {
		nodes, err = parseNodeRacks(reply)
	}
	if err != nil {
		c.logger.Debug("Failed to read the racks of the nodes", slog.Any("error", err))
	}
	c.racks.setNodes(nodes)
}

// detachedLookup is the context of a shared rack lookup, detached from the
// caller. The lookup fills a cache that every read shares, so a cancel of the
// caller must not store an empty result that all reads then fall back over
// until the next lookup, racksTTL away. It keeps the values of the call, so
// the lookup stays in its sign-in, and bounds the lookup on its own.
func (c *IggyTcpClient) detachedLookup(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), responseReadTimeout)
}

// inSyncReplicas reads the in-sync replicas of each partition of the topic,
// page by page.
func (c *IggyTcpClient) inSyncReplicas(ctx context.Context, key topicKey) (map[uint32][]uint8, error) {
	identifiers := []byte(key.stream + key.topic)
	partitions, err := readWholeList(ctx, c, func(ctx context.Context, query iggcon.PageQuery) (*iggcon.Page[iggcon.PartitionContract], error) {
		payload, err := query.AppendBinary(identifiers[:len(identifiers):len(identifiers)])
		if err != nil {
			return nil, err
		}
		reply, err := c.do(ctx, rawRequest{code: command.GetPartitionsCode, payload: payload})
		if err != nil {
			return nil, err
		}
		return binaryserialization.DeserializePartitionsPage(reply)
	})
	if err != nil {
		return nil, err
	}
	inSync := make(map[uint32][]uint8, len(partitions))
	for _, partition := range partitions {
		inSync[partition.Id] = partition.InSyncMembers
	}
	return inSync, nil
}

// parseNodeRacks reads a GetNodeRacks reply: [count u8], then count of
// [node_id u8][rack_len u8][rack], in ascending node id order.
func parseNodeRacks(reply []byte) (map[uint8]string, error) {
	if len(reply) < 1 {
		return nil, ierror.ErrInvalidFormat
	}
	count := int(reply[0])
	nodes := make(map[uint8]string, count)
	position, previous := 1, -1
	for range count {
		if len(reply)-position < 2 {
			return nil, ierror.ErrInvalidFormat
		}
		node, length := reply[position], int(reply[position+1])
		position += 2
		if len(reply)-position < length || int(node) <= previous {
			return nil, ierror.ErrInvalidFormat
		}
		previous = int(node)
		nodes[node] = string(reply[position : position+length])
		position += length
	}
	if position != len(reply) {
		return nil, ierror.ErrInvalidFormat
	}
	return nodes, nil
}

// topicKeyOf splits the encoded stream and topic of a route query.
func topicKeyOf(topic []byte) topicKey {
	streamEnd := fieldPrefixSize + int(topic[1])
	return topicKey{stream: string(topic[:streamEnd]), topic: string(topic[streamEnd:])}
}

// rackCache is what a client with a rack knows about the racks of a
// cluster: the rack of each node, the in-sync replicas of each partition it
// reads, and the nodes and partitions that read from their primary for a
// while. The routes of the client are locked under its lock, never the
// reverse.
type rackCache struct {
	mtx   sync.Mutex
	nodes map[uint8]string
	// nodesDue is when the racks of the nodes need a lookup, zero before the
	// first.
	nodesDue    time.Time
	topics      map[topicKey]*topicRacks
	pausedNodes map[uint8]time.Time
}

type topicRacks struct {
	inSync map[uint32][]uint8
	// inSyncDue is when the in-sync replicas need a lookup, zero before the
	// first.
	inSyncDue time.Time
	// paused holds the partitions that read from their primary until then.
	paused   map[uint32]time.Time
	balanced *balancedPartitions
}

type balancedPartitions struct {
	count      uint32
	due        time.Time
	partitions []uint32
}

// claimNodes reports whether the racks of the nodes need a lookup, which the
// caller then owes. The claim lasts racksTTL, so concurrent callers do not
// all ask.
func (r *rackCache) claimNodes(now time.Time) bool {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	return claim(&r.nodesDue, now)
}

func (r *rackCache) setNodes(nodes map[uint8]string) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	r.nodes = nodes
	for _, topic := range r.topics {
		topic.balanced = nil
	}
}

// claimTopic reports whether the in-sync replicas of the topic need a
// lookup, which the caller then owes, as claimNodes.
func (r *rackCache) claimTopic(key topicKey, now time.Time) bool {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	return claim(&r.topicLocked(key).inSyncDue, now)
}

func (r *rackCache) setTopic(key topicKey, inSync map[uint32][]uint8) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	r.topicLocked(key).inSync = inSync
}

// readNodes replaces each primary in nodes, of the partition at its index,
// with the node that reads the partition, as readNodeLocked picks it.
func (r *rackCache) readNodes(rack string, key topicKey, partitions []uint32, nodes []uint8, now time.Time) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	topic := r.topics[key]
	for index, partition := range partitions {
		nodes[index] = r.readNodeLocked(rack, topic, partition, nodes[index], now)
	}
}

// readNodeLocked is the node that a read of the partition goes to: its
// primary when the primary is in rack, else an in-sync replica in rack that
// is not paused, else its primary. The partitions of one primary spread over
// the replicas in the rack by partition id.
func (r *rackCache) readNodeLocked(rack string, topic *topicRacks, partition uint32, primary uint8, now time.Time) uint8 {
	if topic == nil || r.inRack(primary, rack) || now.Before(topic.paused[partition]) {
		return primary
	}
	members := topic.inSync[partition]
	local := func(node uint8) bool {
		return node != primary && r.inRack(node, rack) && !now.Before(r.pausedNodes[node])
	}
	count := 0
	for _, node := range members {
		if local(node) {
			count++
		}
	}
	if count == 0 {
		return primary
	}
	chosen := int(partition % uint32(count))
	for _, node := range members {
		if !local(node) {
			continue
		}
		if chosen == 0 {
			return node
		}
		chosen--
	}
	return primary
}

func (r *rackCache) inRack(node uint8, rack string) bool {
	nodeRack, known := r.nodes[node]
	return known && nodeRack == rack
}

func (r *rackCache) pauseNode(node uint8, now time.Time) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	if r.pausedNodes == nil {
		r.pausedNodes = make(map[uint8]time.Time)
	}
	r.pausedNodes[node] = now.Add(replicaReadPause)
}

func (r *rackCache) pausePartitions(key topicKey, partitions []uint32, now time.Time) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	topic := r.topicLocked(key)
	if topic.paused == nil {
		topic.paused = make(map[uint32]time.Time)
	}
	for partition, until := range topic.paused {
		if !now.Before(until) {
			delete(topic.paused, partition)
		}
	}
	for _, partition := range partitions {
		topic.paused[partition] = now.Add(replicaReadPause)
	}
}

// balancedPartitions is the set that preferredPartitions picks from the
// primaries that primaryOf names, recomputed at most every
// balancedPartitionsTTL.
func (r *rackCache) balancedPartitions(rack string, key topicKey, count uint32, now time.Time, primaryOf func(uint32) (uint8, bool)) []uint32 {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	if topic := r.topics[key]; topic != nil && topic.balanced != nil && topic.balanced.count == count && now.Before(topic.balanced.due) {
		return topic.balanced.partitions
	}
	partitions, everyPrimaryKnown := preferredPartitions(count, func(partition uint32) (bool, bool) {
		primary, known := primaryOf(partition)
		return known && r.inRack(primary, rack), known
	})
	// While the sends still learn primaries, each one changes the choice.
	if everyPrimaryKnown {
		r.topicLocked(key).balanced = &balancedPartitions{count: count, due: now.Add(balancedPartitionsTTL), partitions: partitions}
	}
	return partitions
}

func (r *rackCache) topicLocked(key topicKey) *topicRacks {
	if topic, found := r.topics[key]; found {
		return topic
	}
	if r.topics == nil {
		r.topics = make(map[topicKey]*topicRacks)
	}
	if len(r.topics) >= maxCachedTopics {
		for old := range r.topics {
			delete(r.topics, old)
			break
		}
	}
	topic := &topicRacks{}
	r.topics[key] = topic
	return topic
}

// preferredPartitions are the partitions below count that a balanced send
// prefers, and whether every primary was known. It prefers those that
// inRack places in the rack of the client, and those whose primary is not
// known yet, so that a send learns it. None when no known primary is in the
// rack, so the sends spread over every partition.
func preferredPartitions(count uint32, inRack func(uint32) (local, known bool)) ([]uint32, bool) {
	var preferred []uint32
	anyLocal, everyKnown := false, true
	for partition := range count {
		local, known := inRack(partition)
		anyLocal = anyLocal || local
		everyKnown = everyKnown && known
		if local || !known {
			preferred = append(preferred, partition)
		}
	}
	if !anyLocal {
		return nil, everyKnown
	}
	return preferred, everyKnown
}

// claim takes the due lookup of due, which is then due again after racksTTL.
func claim(due *time.Time, now time.Time) bool {
	if !due.IsZero() && now.Before(*due) {
		return false
	}
	*due = now.Add(racksTTL)
	return true
}
