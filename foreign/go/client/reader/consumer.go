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

package reader

import (
	"context"
	"errors"
	"iter"
	"sync"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
)

type handlerContextKey struct{}

type handlerContext struct{ context.Context }

func (h *handlerContext) Value(key any) any {
	if key == (handlerContextKey{}) {
		return h
	}
	return h.Context.Value(key)
}

// ReceivedMessage is one message that an IggyConsumer handed over.
type ReceivedMessage struct {
	PartitionID uint32
	Message     iggcon.IggyMessage
	// Checkpoint is the position after the message, for a commit or a mark.
	Checkpoint iggcon.Checkpoint
	// EndsBatch marks the last message of the batch that the reader read.
	EndsBatch bool
}

// IggyConsumer hands over one message at a time from a PartitionReader, as a
// standalone consumer or a consumer group member. Under CommitAuto with
// CommitAfterProcessing a message counts when the next one is asked for or at
// Shutdown, and in Consume once its handler succeeds. A handler that fails
// leaves its message uncounted and ends Consume with its error. Under
// CommitAfterDelivery a message counts when it is handed over, and under
// CommitAfterMarked only Mark counts. One caller at a time calls Next or runs
// Consume.
type IggyConsumer struct {
	reader *PartitionReader
	after  iggcon.CommitAfter
	auto   bool
	mu     sync.Mutex
	batch  *iggcon.PolledMessage
	// generation is the generation of its partition that read batch.
	generation      uint64
	index           int
	uncounted       *ReceivedMessage
	stopping        bool
	handler         *handlerContext
	handlerDone     chan struct{}
	handlerShutdown context.Context
	closeReported   bool
}

// NewIggyConsumer starts a reader with the options of NewPartitionReader. A
// group consumer joins its group before returning.
//
// Group consumers require a comparable client after Unwrap(). Pass a pointer
// if your client contains a map, slice or func field (or an interface field
// holding one). A non-comparable value returns ierror.ErrInvalidCommand.
//
// A second reader or consumer on the same client with identical stream, topic
// and group identifiers also returns ierror.ErrInvalidCommand. A failed join
// or completed shutdown releases the reservation. This guard is Go-only.
func NewIggyConsumer(
	ctx context.Context,
	client iggcon.Client,
	streamId, topicId iggcon.Identifier,
	consumer iggcon.Consumer,
	options ...Option,
) (*IggyConsumer, error) {
	reader, err := NewPartitionReader(ctx, client, streamId, topicId, consumer, options...)
	if err != nil {
		return nil, err
	}
	c := &IggyConsumer{reader: reader}
	if reader.auto != nil {
		c.auto = true
		c.after = reader.auto.After
	}
	return c, nil
}

// Next returns the next message. It fails with a *ReadError for an error of a
// read, after which the consumer goes on.
func (c *IggyConsumer) Next(ctx context.Context) (ReceivedMessage, error) {
	c.countUncounted()
	return c.take(ctx, nil)
}

// Messages yields the messages until ctx ends, Shutdown, or an error, which it yields last.
func (c *IggyConsumer) Messages(ctx context.Context) iter.Seq2[ReceivedMessage, error] {
	return func(yield func(ReceivedMessage, error) bool) {
		for !c.isStopping() {
			message, err := c.Next(ctx)
			if errors.Is(err, ierror.ErrClientShutdown) && c.isStopping() {
				return
			}
			if !yield(message, err) || err != nil {
				return
			}
		}
	}
}

// Consume runs handler on each message, one after another, until ctx ends,
// Shutdown, or the first failure of a handler or a read, which it returns.
func (c *IggyConsumer) Consume(ctx context.Context, handler func(context.Context, ReceivedMessage) error) error {
	c.countUncounted()
	var callbacks []handlerContext
	for {
		message, err := c.take(ctx, &callbacks)
		if err != nil {
			if c.isStopping() {
				return nil
			}
			return err
		}
		if err := c.handle(handler, message); err != nil {
			return err
		}
	}
}

func (c *IggyConsumer) handle(handler func(context.Context, ReceivedMessage) error, message ReceivedMessage) (err error) {
	defer func() {
		c.mu.Lock()
		c.handler = nil
		if c.handlerDone != nil {
			close(c.handlerDone)
			c.handlerDone = nil
		}
		shutdown := c.handlerShutdown
		c.handlerShutdown = nil
		if shutdown != nil {
			c.closeReported = true
		}
		c.mu.Unlock()
		if shutdown != nil {
			if closeErr := c.reader.Close(shutdown); closeErr != nil {
				err = errors.Join(err, closeErr)
			}
		}
	}()
	err = handler(c.handler, message)
	if err == nil && c.auto && c.after == iggcon.CommitAfterProcessing {
		c.reader.countDelivered(message.Checkpoint, 1, message.EndsBatch)
	}
	return err
}

// Commit stores the offset of a checkpoint that the consumer handed over, see PartitionReader.Commit.
func (c *IggyConsumer) Commit(ctx context.Context, checkpoint iggcon.Checkpoint) error {
	return c.reader.Commit(ctx, checkpoint)
}

// Mark counts a checkpoint that the consumer handed over, see PartitionReader.Mark.
func (c *IggyConsumer) Mark(checkpoint iggcon.Checkpoint) error {
	return c.reader.Mark(checkpoint)
}

// Seek sets the next position of a partition, see PartitionReader.Seek. When
// the seek moves, also in the background, the consumer drops the messages of
// the partition that it still holds. A failed seek keeps them.
func (c *IggyConsumer) Seek(ctx context.Context, partitionID uint32, start iggcon.PollingStrategy) error {
	return c.reader.seek(ctx, partitionID, start, func(move func() bool) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if !move() {
			return
		}
		if c.batch != nil && c.batch.PartitionId == partitionID {
			c.batch = nil
		}
		if c.uncounted != nil && c.uncounted.PartitionID == partitionID {
			c.uncounted = nil
		}
	})
}

// Partitions are the partitions of the reader.
func (c *IggyConsumer) Partitions() []uint32 {
	return c.reader.Partitions()
}

// Shutdown stops the consumer and closes the reader. Under every commit policy
// it waits for an active Consume handler to return or ctx to end.
//
// Under CommitAfterProcessing, Shutdown counts the last message from Next or
// Messages. Consume counts a message only when its handler succeeds.
//
// Inside a handler, pass the handler's context or one derived from it.
// Shutdown then returns immediately. Consume closes the reader after the
// handler returns and reports any close error, and a later Shutdown returns
// nil once that close finishes. An unrelated context makes the handler wait
// for itself until that context ends; calling Shutdown(context.Background())
// inside the handler deadlocks and logs a warning after the close budget.
func (c *IggyConsumer) Shutdown(ctx context.Context) error {
	caller, _ := ctx.Value(handlerContextKey{}).(*handlerContext)
	c.mu.Lock()
	c.stopping = true
	if c.handler != nil {
		if caller == c.handler {
			if c.handlerShutdown == nil {
				c.handlerShutdown = context.WithoutCancel(ctx)
			}
			c.mu.Unlock()
			return nil
		}
		if c.handlerDone == nil {
			c.handlerDone = make(chan struct{})
		}
	}
	done := c.handlerDone
	c.countUncountedLocked()
	c.mu.Unlock()
	if done != nil {
		timer := time.NewTimer(closeBudget)
		select {
		case <-done:
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
			c.reader.config.logger.Warn(
				"Shutdown is still waiting for the active Consume handler to return; pass the handler context or one derived from it when calling Shutdown from inside a handler",
			)
			select {
			case <-done:
			case <-ctx.Done():
			}
		}
	}
	err := c.reader.Close(ctx)
	c.mu.Lock()
	reported := c.closeReported
	c.mu.Unlock()
	if reported {
		select {
		case <-c.reader.closeDone:
			return nil
		default:
			return err
		}
	}
	return err
}

func (c *IggyConsumer) isStopping() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stopping
}

func (c *IggyConsumer) take(ctx context.Context, callbacks *[]handlerContext) (ReceivedMessage, error) {
	for {
		c.mu.Lock()
		if c.stopping {
			c.mu.Unlock()
			return ReceivedMessage{}, ierror.ErrClientShutdown
		}
		if callbacks != nil && ctx.Err() != nil {
			c.mu.Unlock()
			return ReceivedMessage{}, ctx.Err()
		}
		message, ok := c.takeHeldLocked()
		if ok {
			if callbacks != nil {
				if len(*callbacks) == 0 {
					*callbacks = make([]handlerContext, len(c.batch.Messages)-c.index+1)
				}
				c.handler = &(*callbacks)[0]
				c.handler.Context = ctx
				*callbacks = (*callbacks)[1:]
			} else if c.auto && c.after == iggcon.CommitAfterProcessing {
				c.uncounted = &message
			}
			c.mu.Unlock()
			return message, nil
		}
		c.mu.Unlock()
		if err := c.hold(ctx); err != nil {
			return ReceivedMessage{}, err
		}
	}
}

// hold waits until the consumer, which holds no message, holds one. It hands
// nothing over, so the message neither counts nor moves the close point of its
// partition.
func (c *IggyConsumer) hold(ctx context.Context) error {
	batch, generation, err := c.reader.next(ctx, false)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.batch = batch
	c.generation = generation
	c.index = 0
	return nil
}

// takeHeld hands over a message that hold left, without waiting.
func (c *IggyConsumer) takeHeld() (ReceivedMessage, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopping {
		return ReceivedMessage{}, false
	}
	message, ok := c.takeHeldLocked()
	if ok && c.auto && c.after == iggcon.CommitAfterProcessing {
		c.uncounted = &message
	}
	return message, ok
}

// countUncounted counts the message handed over last under CommitAfterProcessing.
func (c *IggyConsumer) countUncounted() {
	if !c.auto || c.after != iggcon.CommitAfterProcessing {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.countUncountedLocked()
}

func (c *IggyConsumer) takeHeldLocked() (ReceivedMessage, bool) {
	if c.batch != nil && c.index < len(c.batch.Messages) {
		if message, ok := c.handOverLocked(); ok {
			return message, true
		}
	}
	c.batch = nil
	return ReceivedMessage{}, false
}

func (c *IggyConsumer) handOverLocked() (ReceivedMessage, bool) {
	checkpoint, _ := c.batch.CheckpointAt(c.index)
	endsBatch := c.index == len(c.batch.Messages)-1
	if !c.reader.tryDeliverMessage(checkpoint, c.generation, endsBatch) {
		return ReceivedMessage{}, false
	}
	message := c.batch.Messages[c.index]
	c.index++
	return ReceivedMessage{
		PartitionID: c.batch.PartitionId,
		Message:     message,
		Checkpoint:  checkpoint,
		EndsBatch:   endsBatch,
	}, true
}

func (c *IggyConsumer) countUncountedLocked() {
	if c.uncounted != nil {
		message := c.uncounted
		c.uncounted = nil
		c.reader.countDelivered(message.Checkpoint, 1, message.EndsBatch)
	}
}
