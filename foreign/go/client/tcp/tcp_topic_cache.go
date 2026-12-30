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
	"sync"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
)

// topicKey identifies a topic by the encoded identifiers a caller used, so a
// numeric and a named reference to the same topic stay distinct entries.
type topicKey struct {
	stream string
	topic  string
}

func newTopicKey(streamId, topicId iggcon.Identifier) topicKey {
	stream, _ := streamId.MarshalBinary()
	topic, _ := topicId.MarshalBinary()
	return topicKey{stream: string(stream), topic: string(topic)}
}

func appendTopicKey(dst []byte, streamId, topicId iggcon.Identifier) []byte {
	dst, _ = streamId.AppendBinary(dst)
	dst, _ = topicId.AppendBinary(dst)
	return dst
}

func (k topicKey) wire() string {
	return k.stream + k.topic
}

// topicCache holds partition counts and the producer round-robin cursors.
const maxCachedTopics = 4096

type cachedPartitionCount struct {
	count uint32
	// metadataOp is the highest metadata op observed for this topic. Every
	// lookup must respect it; only a count change advances countOp to
	// invalidate sibling routes.
	metadataOp uint64
	// countOp and evicted are read under polls.mu only. That
	// is race-free because the sole writer, setPartitionsCount via
	// acceptLookup, holds both c.mtx and polls.mu in addition to topics.mtx.
	countOp uint64
	evicted bool
}

type topicCache struct {
	mtx              sync.Mutex
	partitionsCounts map[string]*cachedPartitionCount
	balancedCursors  map[string]uint32
	// zeroedCount tracks entries in partitionsCounts with count == 0 so
	// eviction reclaims zeroed entries before evicting a live topic.
	zeroedCount int
	// evictedFloor is the highest metadataOp among evicted entries. New
	// entries start at this floor so a late lookup cannot restore an old count.
	evictedFloor uint64
}

func (c *topicCache) partitionsCount(key topicKey) (uint32, bool) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if entry := c.partitionsCounts[key.wire()]; entry != nil && entry.count != 0 {
		return entry.count, true
	}
	return 0, false
}

func (c *topicCache) partitionsCountBytes(rawKey []byte) (uint32, bool) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if entry := c.partitionsCounts[string(rawKey)]; entry != nil && entry.count != 0 {
		return entry.count, true
	}
	return 0, false
}

func (c *topicCache) metadataFloor(key topicKey) uint64 {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if entry := c.partitionsCounts[key.wire()]; entry != nil {
		return entry.metadataOp
	}
	return c.evictedFloor
}

func (c *topicCache) setPartitionsCount(key topicKey, count uint32, metadataOp uint64) (*cachedPartitionCount, uint32) {
	wireKey := key.wire()
	c.mtx.Lock()
	defer c.mtx.Unlock()
	entry := c.partitionsCounts[wireKey]
	wasZeroed := entry != nil && entry.count == 0
	if entry == nil {
		if metadataOp < c.evictedFloor {
			return nil, 0
		}
		if c.partitionsCounts == nil {
			c.partitionsCounts = make(map[string]*cachedPartitionCount)
		}
		if len(c.partitionsCounts) >= maxCachedTopics {
			c.evictOneLocked()
		}
		entry = &cachedPartitionCount{metadataOp: c.evictedFloor}
		c.partitionsCounts[wireKey] = entry
		if count == 0 {
			c.zeroedCount++
		}
	}
	if metadataOp < entry.metadataOp {
		if entry.count == 0 {
			return nil, 0
		}
		return entry, entry.count
	}
	if wasZeroed && count != 0 {
		c.zeroedCount--
	} else if !wasZeroed && entry.count != 0 && count == 0 {
		c.zeroedCount++
	}
	if entry.count != count {
		entry.count = count
		entry.countOp = metadataOp
	}
	entry.metadataOp = metadataOp
	return entry, count
}

func (c *topicCache) evictOneLocked() {
	if c.zeroedCount > 0 {
		for old, value := range c.partitionsCounts {
			if value.count == 0 {
				value.evicted = true
				c.evictedFloor = max(c.evictedFloor, value.metadataOp)
				delete(c.partitionsCounts, old)
				c.zeroedCount--
				return
			}
		}
		c.zeroedCount = 0
	}
	for old, value := range c.partitionsCounts {
		value.evicted = true
		c.evictedFloor = max(c.evictedFloor, value.metadataOp)
		delete(c.partitionsCounts, old)
		return
	}
}

func (c *topicCache) forgetCount(key topicKey) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if entry := c.partitionsCounts[key.wire()]; entry != nil && entry.count != 0 {
		entry.count = 0
		c.zeroedCount++
	}
}

// Numeric and named identifiers can refer to the same topic. Keep each
// metadata floor so a delayed lookup cannot restore an older count.
func (c *topicCache) invalidateAll() {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	for _, entry := range c.partitionsCounts {
		if entry.count != 0 {
			entry.count = 0
			c.zeroedCount++
		}
	}
}

// invalidateNamedStreams zeroes counts and restarts balanced cursors for keys
// whose stream identifier is a string name, leaving numeric stream keys intact.
func (c *topicCache) invalidateNamedStreams() {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	for key, entry := range c.partitionsCounts {
		if len(key) > 0 && key[0] == byte(iggcon.StringId) && entry.count != 0 {
			entry.count = 0
			c.zeroedCount++
		}
	}
	for key := range c.balancedCursors {
		if len(key) > 0 && key[0] == byte(iggcon.StringId) {
			delete(c.balancedCursors, key)
		}
	}
}

// invalidateNamedTopics zeroes counts and restarts balanced cursors for keys
// whose topic identifier is a string name, leaving numeric topic keys intact.
func (c *topicCache) invalidateNamedTopics() {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	for key, entry := range c.partitionsCounts {
		if len(key) >= fieldPrefixSize {
			streamEnd := fieldPrefixSize + int(key[1])
			if streamEnd < len(key) && key[streamEnd] == byte(iggcon.StringId) && entry.count != 0 {
				entry.count = 0
				c.zeroedCount++
			}
		}
	}
	for key := range c.balancedCursors {
		if len(key) >= fieldPrefixSize {
			streamEnd := fieldPrefixSize + int(key[1])
			if streamEnd < len(key) && key[streamEnd] == byte(iggcon.StringId) {
				delete(c.balancedCursors, key)
			}
		}
	}
}

// drop restarts the balanced cursor of a deleted topic, then invalidates every
// count.
func (c *topicCache) drop(key topicKey) {
	c.mtx.Lock()
	delete(c.balancedCursors, key.wire())
	c.mtx.Unlock()
	c.invalidateAll()
}

// dropStream restarts the balanced cursor of every topic cached under the
// encoded stream identifier of a deleted stream, then invalidates every count.
func (c *topicCache) dropStream(stream string) {
	c.mtx.Lock()
	for key := range c.balancedCursors {
		if len(key) >= len(stream) && key[:len(stream)] == stream {
			delete(c.balancedCursors, key)
		}
	}
	c.mtx.Unlock()
	c.invalidateAll()
}

// nextBalanced returns the partition a balanced send targets and advances the
// round-robin cursor of the topic.
func (c *topicCache) nextBalanced(key topicKey, partitionsCount uint32) uint32 {
	return c.nextBalancedAmong(key, partitionsCount, nil)
}

// nextBalancedAmong is nextBalanced over preferred, or over every partition
// when preferred is empty. Both share the cursor of the topic.
func (c *topicCache) nextBalancedAmong(key topicKey, partitionsCount uint32, preferred []uint32) uint32 {
	if partitionsCount == 0 {
		return 0
	}
	wireKey := key.wire()
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.balancedCursors == nil {
		c.balancedCursors = make(map[string]uint32)
	}
	if _, found := c.balancedCursors[wireKey]; !found && len(c.balancedCursors) >= maxCachedTopics {
		for old := range c.balancedCursors {
			delete(c.balancedCursors, old)
			break
		}
	}
	cursor := c.balancedCursors[wireKey]
	c.balancedCursors[wireKey]++
	if len(preferred) == 0 {
		return cursor % partitionsCount
	}
	return preferred[cursor%uint32(len(preferred))]
}

// nextBalancedBytes is nextBalanced without allocating a string key on hit.
func (c *topicCache) nextBalancedBytes(rawKey []byte, partitionsCount uint32) uint32 {
	if partitionsCount == 0 {
		return 0
	}
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.balancedCursors == nil {
		c.balancedCursors = make(map[string]uint32)
	}
	cursor, found := c.balancedCursors[string(rawKey)]
	if !found {
		if len(c.balancedCursors) >= maxCachedTopics {
			for old := range c.balancedCursors {
				delete(c.balancedCursors, old)
				break
			}
		}
		c.balancedCursors[string(rawKey)] = 1
		return 0
	}
	partition := cursor % partitionsCount
	c.balancedCursors[string(rawKey)] = cursor + 1
	return partition
}

// clearCounts forgets the partition counts so a new session rereads current
// metadata. Balanced cursors survive on purpose: they are client-side
// fairness state with no dependency on cluster metadata, and resetting them
// on a reconnect would point every producer's first post-failover batch at
// partition 0 at once.
func (c *topicCache) clearCounts() {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	clear(c.partitionsCounts)
	c.zeroedCount = 0
	c.evictedFloor = 0
}
