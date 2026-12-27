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

// topicCache holds partition counts and the producer round-robin cursors.
const maxCachedTopics = 4096

type cachedPartitionCount struct {
	count uint32
	// Every lookup must respect metadataOp. Only a count change invalidates sibling routes.
	metadataOp uint64
	countOp    uint64
	evicted    bool
}

type topicCache struct {
	mtx              sync.Mutex
	partitionsCounts map[topicKey]*cachedPartitionCount
	balancedCursors  map[topicKey]uint32
}

func (c *topicCache) partitionsCount(key topicKey) (uint32, bool) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if entry := c.partitionsCounts[key]; entry != nil && entry.count != 0 {
		return entry.count, true
	}
	return 0, false
}

func (c *topicCache) metadataFloor(key topicKey) uint64 {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if entry := c.partitionsCounts[key]; entry != nil {
		return entry.metadataOp
	}
	return 0
}

func (c *topicCache) setPartitionsCount(key topicKey, count uint32, metadataOp uint64) (*cachedPartitionCount, uint32) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	entry := c.partitionsCounts[key]
	if entry == nil {
		if c.partitionsCounts == nil {
			c.partitionsCounts = make(map[topicKey]*cachedPartitionCount)
		}
		if len(c.partitionsCounts) >= maxCachedTopics {
			for old, value := range c.partitionsCounts {
				value.evicted = true
				delete(c.partitionsCounts, old)
				break
			}
		}
		entry = &cachedPartitionCount{}
		c.partitionsCounts[key] = entry
	}
	if metadataOp < entry.metadataOp {
		if entry.count == 0 {
			return nil, 0
		}
		return entry, entry.count
	}
	if entry.count != count {
		entry.count = count
		entry.countOp = metadataOp
	}
	entry.metadataOp = metadataOp
	return entry, count
}

func (c *topicCache) forgetCount(key topicKey) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if entry := c.partitionsCounts[key]; entry != nil {
		entry.count = 0
	}
}

// Numeric and named identifiers can refer to the same topic. Keep each
// metadata floor so a delayed lookup cannot restore an older count.
func (c *topicCache) invalidateAll() {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	for _, entry := range c.partitionsCounts {
		entry.count = 0
	}
}

// drop restarts the balanced cursor of a deleted topic, then invalidates every
// count.
func (c *topicCache) drop(key topicKey) {
	c.mtx.Lock()
	delete(c.balancedCursors, key)
	c.mtx.Unlock()
	c.invalidateAll()
}

// dropStream restarts the balanced cursor of every topic cached under the
// encoded stream identifier of a deleted stream, then invalidates every count.
func (c *topicCache) dropStream(stream string) {
	c.mtx.Lock()
	for key := range c.balancedCursors {
		if key.stream == stream {
			delete(c.balancedCursors, key)
		}
	}
	c.mtx.Unlock()
	c.invalidateAll()
}

// nextBalanced returns the partition a balanced send targets and advances the
// round-robin cursor of the topic.
func (c *topicCache) nextBalanced(key topicKey, partitionsCount uint32) uint32 {
	if partitionsCount == 0 {
		return 0
	}
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.balancedCursors == nil {
		c.balancedCursors = make(map[topicKey]uint32)
	}
	if _, found := c.balancedCursors[key]; !found && len(c.balancedCursors) >= maxCachedTopics {
		for old := range c.balancedCursors {
			delete(c.balancedCursors, old)
			break
		}
	}
	partition := c.balancedCursors[key] % partitionsCount
	c.balancedCursors[key]++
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
}
