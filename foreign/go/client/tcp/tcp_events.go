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

// diagnosticEventCapacity bounds the events one idle subscriber may pend.
// A subscriber that never reads keeps memory bounded: once full, publish
// drops its oldest pending event, never the newest, as the Rust channel's
// overflow mode does.
const diagnosticEventCapacity = 1000

// eventBroadcaster fans each published DiagnosticEvent out to every
// subscriber's own channel, so subscribers never compete for events.
type eventBroadcaster struct {
	mtx    sync.Mutex
	subs   []chan iggcon.DiagnosticEvent
	closed bool
}

func (b *eventBroadcaster) subscribe() <-chan iggcon.DiagnosticEvent {
	ch := make(chan iggcon.DiagnosticEvent, diagnosticEventCapacity)
	b.mtx.Lock()
	if b.closed {
		close(ch)
	} else {
		b.subs = append(b.subs, ch)
	}
	b.mtx.Unlock()
	return ch
}

func (b *eventBroadcaster) publish(event iggcon.DiagnosticEvent) {
	b.mtx.Lock()
	defer b.mtx.Unlock()
	for _, ch := range b.subs {
		select {
		case ch <- event:
		default:
			<-ch
			ch <- event
		}
	}
}

// close ends every subscription. Calls to publish after it do nothing.
func (b *eventBroadcaster) close() {
	b.mtx.Lock()
	defer b.mtx.Unlock()
	b.closed = true
	for _, ch := range b.subs {
		close(ch)
	}
	b.subs = nil
}

// SubscribeEvents returns a channel that receives every DiagnosticEvent the
// client publishes from the call on. On a shut down client the channel is
// already closed.
func (c *IggyTcpClient) SubscribeEvents() <-chan iggcon.DiagnosticEvent {
	return c.events.subscribe()
}
