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
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/vsr"
)

const (
	linkWriterCapacity  = 32
	linkPendingCapacity = 256
	linkReaderCapacity  = 256 * 1024
	// linkSilenceTimeout is as long as the Rust SDK waits for the answer to a
	// keepalive ping. It is apart from the heartbeat interval, so a ping that
	// is answered late or refused costs no link.
	linkSilenceTimeout = 30 * time.Second
)

type linkReply struct {
	header [vsr.HeaderSize]byte
	body   []byte
	err    error
}

type linkPending struct{ reply chan linkReply }

type tcpLink struct {
	boundFence       uint64
	boundFenceAtomic atomic.Uint64
	protocol         uint32
	bindGate         chan struct{}
	conn             net.Conn
	endpoint         string
	mu               sync.Mutex
	pending          map[uint64]*linkPending
	capacity         chan struct{}
	writes           chan *operationFrame
	closed           chan struct{}
	senders          sync.WaitGroup
	closeOnce        sync.Once
	done             sync.WaitGroup
	// probe is the slot of the heartbeat ping. Requests that wait for their
	// replies can hold every slot of capacity, and the ping still goes out.
	// The server lets a ping pass its queue in the same way.
	probe chan struct{}
	// heard counts the reads that brought bytes from the peer.
	heard atomic.Uint64
	// Per-link pools keep pooled channels and timers scoped to the link's
	// lifecycle (and any testing/synctest bubble that owns it).
	pendingPool sync.Pool
	timerPool   sync.Pool
}

func (l *tcpLink) acquirePending() *linkPending {
	if p, ok := l.pendingPool.Get().(*linkPending); ok {
		return p
	}
	return &linkPending{reply: make(chan linkReply, 1)}
}

func (l *tcpLink) releasePending(p *linkPending) {
	l.pendingPool.Put(p)
}

func (l *tcpLink) acquireWaitTimer(d time.Duration) *time.Timer {
	if t, ok := l.timerPool.Get().(*time.Timer); ok {
		t.Reset(d)
		return t
	}
	return time.NewTimer(d)
}

func (l *tcpLink) releaseWaitTimer(t *time.Timer) {
	t.Stop()
	l.timerPool.Put(t)
}

func newTCPLink(conn net.Conn, endpoint string) *tcpLink {
	link := &tcpLink{bindGate: make(chan struct{}, 1), conn: conn, endpoint: endpoint, pending: make(map[uint64]*linkPending), capacity: make(chan struct{}, linkPendingCapacity), probe: make(chan struct{}, 1), writes: make(chan *operationFrame, linkWriterCapacity), closed: make(chan struct{})}
	link.done.Add(2)
	go link.writeLoop()
	go link.readLoop()
	return link
}

func (l *tcpLink) exchange(ctx context.Context, frame *operationFrame) (linkReply, bool) {
	return l.exchangeWithClose(ctx, nil, frame)
}

func (l *tcpLink) exchangeWithClose(
	ctx context.Context,
	client *IggyTcpClient,
	frame *operationFrame,
) (linkReply, bool) {
	var closeDone <-chan struct{}
	if client != nil {
		if client.isClosed.Load() {
			return linkReply{err: ierror.ErrClientShutdown}, false
		}
		closeDone = client.closed
	}
	slots := l.capacity
	if frame.probe {
		slots = l.probe
	}
	select {
	case slots <- struct{}{}:
	default:
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return linkReply{err: ierror.ErrTransientNotAccepted}, false
		case <-l.closed:
			return linkReply{err: ierror.ErrTransientNotAccepted}, false
		case <-closeDone:
			return linkReply{err: ierror.ErrClientShutdown}, false
		}
	}
	pending := l.acquirePending()
	id := vsr.StampedRequestID(frame.data)
	l.mu.Lock()
	select {
	case <-l.closed:
		l.mu.Unlock()
		<-slots
		l.releasePending(pending)
		return linkReply{err: ierror.ErrTransientNotAccepted}, false
	default:
	}
	if client != nil && client.isClosed.Load() {
		l.mu.Unlock()
		<-slots
		l.releasePending(pending)
		return linkReply{err: ierror.ErrClientShutdown}, false
	}
	// A select picks a ready case at random, so a cancelled caller must be refused before its frame is queued.
	if l.pending[id] != nil || ctx.Err() != nil {
		l.mu.Unlock()
		<-slots
		l.releasePending(pending)
		return linkReply{err: ierror.ErrTransientNotAccepted}, false
	}
	l.pending[id] = pending
	l.senders.Add(1)
	l.mu.Unlock()
	cancelled := false
	defer func() {
		l.mu.Lock()
		if l.pending[id] == pending {
			delete(l.pending, id)
		}
		l.mu.Unlock()
		if !cancelled {
			<-slots
		}
	}()
	queued := frame.acquire()
	var err error
	committing := client != nil && frame.uncancellable
	if committing {
		err = client.beginCommit(ctx, l)
	} else if client != nil && client.isClosed.Load() {
		err = ierror.ErrClientShutdown
	}
	if err == nil {
		select {
		case l.writes <- queued:
		default:
			select {
			case l.writes <- queued:
			case <-ctx.Done():
				err = ierror.ErrTransientNotAccepted
			case <-l.closed:
				err = ierror.ErrTransientNotAccepted
			case <-closeDone:
				err = ierror.ErrClientShutdown
			}
		}
		// Once queued, the driver releases the count after recording the outcome.
		if committing && err != nil {
			client.commits.Done()
		}
	}
	l.senders.Done()
	if err != nil {
		queued.release()
		return linkReply{err: err}, false
	}
	caller := ctx
	if !frame.uncancellable {
		if op, ok := ctx.(*opContext); ok && !op.materialized.Load() && op.parent.Done() == nil {
			remaining := time.Until(op.deadline)
			if remaining <= 0 {
				cancelled = l.cancelDeferred(id, pending, frame.data)
				return linkReply{err: ierror.ErrTransientNotCommitted}, true
			}
			timer := l.acquireWaitTimer(remaining)
			select {
			case reply := <-pending.reply:
				l.releaseWaitTimer(timer)
				l.releasePending(pending)
				return reply, true
			case <-timer.C:
				l.releaseWaitTimer(timer)
				cancelled = l.cancelDeferred(id, pending, frame.data)
				return linkReply{err: ierror.ErrTransientNotCommitted}, true
			case <-l.closed:
				l.releaseWaitTimer(timer)
				select {
				case reply := <-pending.reply:
					l.releasePending(pending)
					return reply, true
				default:
				}
				return linkReply{err: ierror.ErrTransientNotCommitted}, true
			}
		}
	}
	ctx, stopWaiting := replyContext(ctx, frame)
	defer stopWaiting()
	if frame.uncancellable {
		select {
		case reply := <-pending.reply:
			l.releasePending(pending)
			return reply, true
		case <-caller.Done():
			// The server answers the cancelled request once, refused or with what it stored.
			if errors.Is(caller.Err(), context.Canceled) {
				l.queueCancellation(frame.data)
			}
		case <-ctx.Done():
		case <-l.closed:
		}
	}
	select {
	case reply := <-pending.reply:
		l.releasePending(pending)
		return reply, true
	case <-ctx.Done():
		if !frame.uncancellable {
			cancelled = l.cancelDeferred(id, pending, frame.data)
		}
		return linkReply{err: ierror.ErrTransientNotCommitted}, true
	case <-l.closed:
		select {
		case reply := <-pending.reply:
			l.releasePending(pending)
			return reply, true
		default:
		}
		return linkReply{err: ierror.ErrTransientNotCommitted}, true
	}
}

// replyContext is the context of the wait for the reply of frame once it is
// sent. The caller of an uncancellable frame waits for its reply until the
// deadline of ctx, also after ctx is cancelled.
func replyContext(ctx context.Context, frame *operationFrame) (context.Context, context.CancelFunc) {
	if !frame.uncancellable {
		return ctx, func() {}
	}
	detached := context.WithoutCancel(ctx)
	if deadline, bounded := ctx.Deadline(); bounded {
		return context.WithDeadline(detached, deadline)
	}
	return detached, func() {}
}

// cancelDeferred removes the pending entry of a deferred poll or fetch whose caller stopped waiting, and queues its cancellation behind it,
// so that the server frees the parked request. A reply that comes later
// finds no entry and is dropped. The cancellation keeps the capacity slot of
// the request until it is queued, so a stalled writer holds a bounded number
// of them. It returns false when nothing was cancelled.
func (l *tcpLink) cancelDeferred(id uint64, pending *linkPending, frame []byte) bool {
	cancellation, deferred := vsr.DeferredCancellation(frame)
	if !deferred {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	// The reply or the close of the link came first.
	if l.pending[id] != pending {
		return false
	}
	delete(l.pending, id)
	l.senders.Add(1)
	go func() {
		defer func() { <-l.capacity }()
		defer l.senders.Done()
		select {
		case l.writes <- newOperationFrame(cancellation, nil):
		case <-l.closed:
		}
	}()
	return true
}

// queueCancellation queues the cancellation of a deferred request whose caller
// stopped waiting and keeps its pending entry, so its reply still arrives.
func (l *tcpLink) queueCancellation(frame []byte) {
	cancellation, deferred := vsr.DeferredCancellation(frame)
	if !deferred {
		return
	}
	l.mu.Lock()
	select {
	case <-l.closed:
		l.mu.Unlock()
		return
	default:
	}
	l.senders.Add(1)
	l.mu.Unlock()
	go func() {
		defer l.senders.Done()
		select {
		case l.writes <- newOperationFrame(cancellation, nil):
		case <-l.closed:
		}
	}()
}

func (l *tcpLink) close(err error) {
	l.closeOnce.Do(func() {
		l.mu.Lock()
		for id, pending := range l.pending {
			pending.reply <- linkReply{err: err}
			delete(l.pending, id)
		}
		close(l.closed)
		l.mu.Unlock()
		_ = l.conn.Close()
	})
}

func (l *tcpLink) writeLoop() {
	defer l.done.Done()
	defer func() {
		l.senders.Wait()
		for {
			select {
			case frame := <-l.writes:
				frame.release()
			default:
				return
			}
		}
	}()
	for {
		select {
		case <-l.closed:
			return
		case frame := <-l.writes:
			remaining := frame.data
			var writeErr error
			for len(remaining) > 0 {
				count, err := l.conn.Write(remaining)
				if err != nil || count == 0 {
					writeErr = ierror.ErrTransientNotCommitted
					break
				}
				remaining = remaining[count:]
			}
			frame.release()
			if writeErr != nil {
				l.close(writeErr)
				return
			}
		}
	}
}

func (l *tcpLink) readLoop() {
	defer l.done.Done()
	reader := bufio.NewReaderSize(heardReader{l}, linkReaderCapacity)
	for {
		var reply linkReply
		if _, err := io.ReadFull(reader, reply.header[:]); err != nil {
			l.close(ierror.ErrTransientNotCommitted)
			return
		}
		size := vsr.ReadSize(&reply.header)
		if size < vsr.HeaderSize || size > vsr.MaxFrameSize {
			l.close(ierror.ErrInvalidCommand)
			return
		}
		if bodyLen := int(size) - vsr.HeaderSize; bodyLen > 0 {
			reply.body = make([]byte, bodyLen)
			if _, err := io.ReadFull(reader, reply.body); err != nil {
				l.close(ierror.ErrTransientNotCommitted)
				return
			}
		}
		if vsr.PeekCommand(&reply.header) == vsr.FrameEviction {
			eviction := vsr.ReadEviction(&reply.header)
			// The server drops a stale connection but keeps its session, so
			// the link is lost and the next one binds the same session.
			if eviction.Reason == vsr.EvictionStaleClient {
				l.close(ierror.ErrTransientNotCommitted)
				return
			}
			l.close(vsr.NewEvictionError(eviction))
			return
		}
		if vsr.PeekCommand(&reply.header) != vsr.FrameReply {
			l.close(ierror.ErrInvalidCommand)
			return
		}
		id := vsr.ReadReplyRequestID(&reply.header)
		l.mu.Lock()
		if pending := l.pending[id]; pending != nil {
			delete(l.pending, id)
			pending.reply <- reply
		}
		l.mu.Unlock()
	}
}

// heardReader reads the connection of a link and counts each read that brings
// bytes. A reply of many megabytes can take longer to arrive than the silence
// that retires a link, so the count follows the bytes and not the frames.
type heardReader struct{ link *tcpLink }

func (r heardReader) Read(buffer []byte) (int, error) {
	count, err := r.link.conn.Read(buffer)
	if count > 0 {
		r.link.heard.Add(1)
	}
	return count, err
}

// isBound reports whether the link carries the session of fence. A link binds
// once per session: each request carries its own metadata floor, so a rising
// watermark needs no new bind.
func (l *tcpLink) isBound(fence uint64) bool {
	return fence != 0 && l.boundFenceAtomic.Load() == fence
}

func (l *tcpLink) bindProtocol(fence uint64, protocol uint32) {
	l.mu.Lock()
	l.boundFence = fence
	l.protocol = protocol
	l.boundFenceAtomic.Store(fence)
	l.mu.Unlock()
}

func (l *tcpLink) protocolAt(fence uint64) uint32 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.boundFence != fence {
		return 0
	}
	return l.protocol
}
