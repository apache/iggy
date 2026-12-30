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
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestFramePool_ReturnedBytesServeTheNextFrame pins the frame pool's promise: every way a frame gives up its bytes returns them, so the next frame of that size allocates only itself
func TestFramePool_ReturnedBytesServeTheNextFrame(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector makes sync.Pool drop entries at random")
	}
	registry := newOperationRegistry(DefaultMaxPendingOperations, DefaultMaxPendingOperationBytes)
	reservation := &frameReservation{owner: registry}
	request := make([]byte, 64<<10)
	for name, giveUp := range map[string]func(*operationFrame){
		"its last holder released it": func(f *operationFrame) { f.release() },
		"the registry released it last": func(f *operationFrame) {
			registry.mu.Lock()
			f.releaseRegistryLocked(registry)
			registry.mu.Unlock()
		},
	} {
		allocs := testing.AllocsPerRun(100, func() {
			frame := copyFrame(request)
			frame.reservation = reservation
			giveUp(frame)
		})
		assert.LessOrEqual(t, allocs, 1.0, name)
	}
}

// TestFramePool_AFrameHoldsLessThanTwiceItsLength pins the bound that the byte limit of the registry relies on: whatever bytes the frame before it returned, a frame takes only bytes of its own size class
func TestFramePool_AFrameHoldsLessThanTwiceItsLength(t *testing.T) {
	source := make([]byte, maxPooledBufSize+1)
	for boundary := 1; boundary <= maxPooledBufSize; boundary *= 2 {
		for _, size := range []int{boundary, boundary + 1} {
			for _, earlier := range []int{min(2*boundary, maxPooledBufSize), maxPooledBufSize} {
				// sync.Pool hands the bytes that a goroutine returned last to its next take
				copyFrame(source[:earlier]).release()
				frame := copyFrame(source[:size])
				assert.Less(t, cap(frame.data), 2*size, "a frame of %d bytes after one of %d", size, earlier)
				assert.Equal(t, size <= maxPooledBufSize, frame.pooled != nil, "only a frame within the ceiling takes pooled bytes, size %d", size)
				frame.release()
			}
		}
	}
}

// TestFramePool_LongerFramesOfAClassTakeTheSameBytes pins the capacity of pooled bytes: frames that grow by a byte within one size class take the bytes that the first of them allocated
func TestFramePool_LongerFramesOfAClassTakeTheSameBytes(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector makes sync.Pool drop entries at random")
	}
	source := make([]byte, 256<<10)
	size := 192 << 10
	// AllocsPerRun discards its warm-up run, which is the one that allocates the bytes
	allocs := testing.AllocsPerRun(127, func() {
		copyFrame(source[:size]).release()
		size++
	})
	assert.LessOrEqual(t, allocs, 1.0, "each frame allocates at most itself")
}
