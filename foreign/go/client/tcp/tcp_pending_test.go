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

// TestOperationFramePool_ReturnedBytesAllocateNothingForTheNextFrame pins the frame pool's promise: every way a frame gives up its bytes returns them, so the copy the next operation owns allocates nothing
func TestOperationFramePool_ReturnedBytesAllocateNothingForTheNextFrame(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector makes sync.Pool drop entries at random")
	}
	registry := newOperationRegistry(DefaultMaxPendingOperations, DefaultMaxPendingOperationBytes)
	request := make([]byte, 64<<10)
	for name, giveUp := range map[string]func(*operationFrame){
		"no operation took the copy":  func(f *operationFrame) { putFrameBytes(f.pooled, f.data) },
		"its last holder released it": func(f *operationFrame) { f.release() },
		"the registry released it last": func(f *operationFrame) {
			registry.mu.Lock()
			f.releaseRegistryLocked(registry)
			registry.mu.Unlock()
		},
	} {
		// The frame is reused so that only its bytes are counted
		frame := operationFrame{reservation: &frameReservation{owner: registry}}
		allocs := testing.AllocsPerRun(100, func() {
			// The copy is taken the way driveWithProtocol takes it
			pooled := operationFramePool.Get().(*[]byte)
			frame.data, frame.pooled = append((*pooled)[:0], request...), pooled
			frame.refs.Store(1)
			giveUp(&frame)
		})
		assert.Zero(t, allocs, name)
	}
}
