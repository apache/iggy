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
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func autoConsumer(t *testing.T, client *fakeClient, after iggcon.CommitAfter) *IggyConsumer {
	t.Helper()
	auto := iggcon.AutoCommit{Every: iggcon.CommitEvery{Kind: iggcon.CommitEveryMessage}, After: after}
	consumer, err := NewIggyConsumer(context.Background(), client, identifier(t, 1), identifier(t, 2),
		iggcon.NewSingleConsumer(identifier(t, 3)), WithPartitions(1),
		WithPollOptions(withCommit(waitOneSecond, iggcon.AutoCommitPolicy(auto))), WithRetryInterval(100*time.Millisecond))
	require.NoError(t, err)
	return consumer
}

func TestIggyConsumer_CountsAMessageWhenTheNextIsAskedForAndTheLastAtShutdown(t *testing.T) {
	client := newFakeClient()
	consumer := autoConsumer(t, client, iggcon.CommitAfterProcessing)
	go func() { client.nextRead(t).answer(section(1, 0, 1)) }()

	first, err := consumer.Next(context.Background())
	require.NoError(t, err)
	assert.Equal(t, uint64(0), first.Checkpoint.Offset())
	assert.Empty(t, client.recordedStores())
	_, err = consumer.Next(context.Background())
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(client.recordedStores()) == 1 }, testTimeout, 5*time.Millisecond)
	assert.Equal(t, []store{{1, 0}}, client.recordedStores())

	require.NoError(t, consumer.Shutdown(context.Background()))

	assert.Equal(t, []store{{1, 0}, {1, 1}}, client.recordedStores())
}

// A handler that fails leaves its message uncounted and ends the loop with its error.
func TestIggyConsumer_CountsAfterASuccessfulHandlerAndEndsOnAFailedOne(t *testing.T) {
	client := newFakeClient()
	consumer := autoConsumer(t, client, iggcon.CommitAfterProcessing)
	go func() { client.nextRead(t).answer(section(1, 0, 1, 2)) }()
	failure := errors.New("handler failed")
	var handled []uint64

	err := consumer.Consume(context.Background(), func(_ context.Context, message ReceivedMessage) error {
		handled = append(handled, message.Checkpoint.Offset())
		if message.Checkpoint.Offset() == 2 {
			return failure
		}
		return nil
	})

	require.ErrorIs(t, err, failure)
	assert.Equal(t, []uint64{0, 1, 2}, handled)
	require.NoError(t, consumer.Shutdown(context.Background()))
	assert.Equal(t, uint64(1), client.recordedStores()[len(client.recordedStores())-1].offset,
		"the failed message stays uncounted")
}

func TestIggyConsumer_ShutdownWaitsForRunningHandlerAndCountsItsMessage(t *testing.T) {
	t.Run("waits for running handler", func(t *testing.T) {
		client := newFakeClient()
		consumer := autoConsumer(t, client, iggcon.CommitAfterProcessing)
		read := client.nextRead(t)
		read.answer(section(1, 0, 1))

		inHandler := make(chan struct{})
		release := make(chan struct{})
		consumeDone := make(chan error, 1)
		go func() {
			consumeDone <- consumer.Consume(context.Background(), func(_ context.Context, _ ReceivedMessage) error {
				close(inHandler)
				<-release
				return nil
			})
		}()

		<-inHandler
		shutdownDone := make(chan error, 1)
		go func() { shutdownDone <- consumer.Shutdown(context.Background()) }()

		require.Eventually(t, consumer.isStopping, testTimeout, time.Millisecond)
		select {
		case err := <-shutdownDone:
			close(release)
			t.Fatalf("Shutdown returned before running handler finished: %v", err)
		default:
		}

		close(release)
		require.NoError(t, <-shutdownDone)
		require.NoError(t, <-consumeDone)
		stores := client.recordedStores()
		require.NotEmpty(t, stores)
		assert.Equal(t, uint64(0), stores[len(stores)-1].offset, "handler message must be counted and stored on Shutdown")
	})

	t.Run("handler calling shutdown with its context does not deadlock", func(t *testing.T) {
		client := newFakeClient()
		consumer := autoConsumer(t, client, iggcon.CommitAfterProcessing)
		read := client.nextRead(t)
		read.answer(section(1, 0))

		done := make(chan error, 1)
		go func() {
			done <- consumer.Consume(context.Background(), func(ctx context.Context, _ ReceivedMessage) error {
				return consumer.Shutdown(ctx)
			})
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
			assert.Equal(t, []store{{1, 0}}, client.recordedStores())
		case <-time.After(testTimeout):
			t.Fatal("Shutdown from inside handler deadlocked")
		}
	})
}

func TestIggyConsumer_ReportsBothHandlerAndLeaveErrorsOnHandlerShutdown(t *testing.T) {
	client := newFakeClient()
	client.assignments <- []uint32{1}
	client.leaveErr = errors.New("leave failed")
	consumer, err := NewIggyConsumer(t.Context(), client, identifier(t, 1), identifier(t, 2),
		iggcon.NewGroupConsumer(identifier(t, 9)), WithPollOptions(withCommit(waitOneSecond, iggcon.AutoCommitPolicy(iggcon.DefaultAutoCommit()))))
	require.NoError(t, err)
	client.nextRead(t).answer(section(1, 3, 4))
	handlerErr := errors.New("processing failed")
	err = consumer.Consume(t.Context(), func(ctx context.Context, _ ReceivedMessage) error {
		derived, cancel := context.WithTimeout(ctx, testTimeout)
		defer cancel()
		require.NoError(t, consumer.Shutdown(derived))
		return handlerErr
	})
	require.ErrorIs(t, err, handlerErr)
	require.ErrorIs(t, err, client.leaveErr)
	require.NoError(t, consumer.Shutdown(t.Context()), "subsequent Shutdown must not duplicate close error already reported by Consume")
	require.Empty(t, client.recordedStores())
	require.Equal(t, []string{"join", "leave"}, client.membership)
}

func TestIggyConsumer_ShutdownDeadlineLeavesAnUnfinishedHandlerUncommitted(t *testing.T) {
	client := newFakeClient()
	consumer := autoConsumer(t, client, iggcon.CommitAfterProcessing)
	client.nextRead(t).answer(section(1, 3, 4))
	started, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- consumer.Consume(t.Context(), func(context.Context, ReceivedMessage) error {
			close(started)
			<-release
			return nil
		})
	}()
	<-started
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	err := consumer.Shutdown(expired)
	close(release)
	require.NoError(t, err)
	require.NoError(t, <-done)
	require.Empty(t, client.recordedStores())
}

func TestIggyConsumer_ShutdownCountsTheLastMessageWhenIterationStopsEarly(t *testing.T) {
	client := newFakeClient()
	consumer := autoConsumer(t, client, iggcon.CommitAfterProcessing)
	client.nextRead(t).answer(section(1, 3, 4))
	for message, err := range consumer.Messages(t.Context()) {
		require.NoError(t, err)
		require.Equal(t, uint64(3), message.Checkpoint.Offset())
		break
	}
	require.Empty(t, client.recordedStores())
	require.NoError(t, consumer.Shutdown(t.Context()))
	require.Equal(t, []store{{1, 3}}, client.recordedStores())
}

func TestIggyConsumer_WaitsForTheCurrentHandlerWithAnEarlierContext(t *testing.T) {
	client := newFakeClient()
	consumer := autoConsumer(t, client, iggcon.CommitAfterProcessing)
	client.nextRead(t).answer(section(1, 0, 1))
	previous := make(chan context.Context, 1)
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		var prior context.Context
		done <- consumer.Consume(t.Context(), func(ctx context.Context, message ReceivedMessage) error {
			if prior == nil {
				prior = ctx
				return nil
			}
			previous <- prior
			<-release
			return nil
		})
	}()
	earlier := <-previous
	shutdown := make(chan error, 1)
	go func() { shutdown <- consumer.Shutdown(earlier) }()
	require.Eventually(t, consumer.isStopping, testTimeout, time.Millisecond)
	select {
	case err := <-shutdown:
		close(release)
		t.Fatalf("Shutdown with an earlier handler context returned before current handler finished: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-done)
	require.NoError(t, <-shutdown)
	require.Equal(t, uint64(1), client.offsets[1])
}

func TestIggyConsumer_MessagesEndsWithoutErrorOnShutdown(t *testing.T) {
	client := newFakeClient()
	consumer := autoConsumer(t, client, iggcon.CommitAfterDelivery)
	var yieldedErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		for _, err := range consumer.Messages(context.Background()) {
			if err != nil {
				yieldedErr = err
			}
		}
	}()
	// Wait until Messages is waiting in Next.
	require.Eventually(t, func() bool {
		consumer.reader.mu.Lock()
		defer consumer.reader.mu.Unlock()
		return len(consumer.reader.waiters) > 0
	}, testTimeout, 5*time.Millisecond)

	require.NoError(t, consumer.Shutdown(context.Background()))
	<-done
	assert.NoError(t, yieldedErr, "Messages must end without yielding ErrClientShutdown on normal Shutdown")
}

// Under OnRead the server stored the whole batch, so Shutdown moves the offset back to the last message handed over.
func TestIggyConsumer_MovesTheOffsetBackToTheLastMessageHandedOverAtShutdownUnderOnRead(t *testing.T) {
	client := newFakeClient()
	consumer, err := NewIggyConsumer(context.Background(), client, identifier(t, 1), identifier(t, 2),
		iggcon.NewSingleConsumer(identifier(t, 3)), WithPartitions(1),
		WithPollOptions(withCommit(waitOneSecond, iggcon.OnReadCommit())))
	require.NoError(t, err)
	go func() { client.nextRead(t).answer(section(1, 0, 1, 2, 3)) }()
	_, err = consumer.Next(context.Background())
	require.NoError(t, err)
	_, err = consumer.Next(context.Background())
	require.NoError(t, err)

	require.NoError(t, consumer.Shutdown(context.Background()))

	assert.Equal(t, []store{{1, 1}}, client.recordedStores())
}

func TestIggyConsumer_DoesNotHandOverHeldBatchAfterReaderCloses(t *testing.T) {
	client := newFakeClient()
	consumer, err := NewIggyConsumer(context.Background(), client, identifier(t, 1), identifier(t, 2),
		iggcon.NewSingleConsumer(identifier(t, 3)), WithPartitions(1),
		WithPollOptions(withCommit(waitOneSecond, iggcon.OnReadCommit())))
	require.NoError(t, err)
	go func() { client.nextRead(t).answer(section(1, 0, 1, 2)) }()
	first, err := consumer.Next(context.Background())
	require.NoError(t, err)
	assert.Equal(t, uint64(0), first.Checkpoint.Offset())

	require.NoError(t, consumer.reader.Close(context.Background()))

	_, err = consumer.Next(context.Background())
	assert.ErrorIs(t, err, ierror.ErrClientShutdown, "held batch must not be handed over after reader closes")
}

func TestIggyConsumer_ShutdownWaitsForAnAutomaticStoreWithoutCancellingIt(t *testing.T) {
	client := newFakeClient()
	client.storeStarted = make(chan context.Context, 4)
	client.storeRelease = make(chan struct{})
	consumer := autoConsumer(t, client, iggcon.CommitAfterDelivery)
	client.nextRead(t).answer(section(1, 0))
	_, err := consumer.Next(context.Background())
	require.NoError(t, err)
	var storeContext context.Context
	select {
	case storeContext = <-client.storeStarted:
	case <-time.After(testTimeout):
		t.Fatal("the automatic store did not start")
	}
	closed := make(chan error, 1)
	go func() { closed <- consumer.Shutdown(context.Background()) }()
	<-consumer.reader.run.Done()
	assert.NoError(t, storeContext.Err(), "shutdown must let an admitted automatic store settle")
	close(client.storeRelease)
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(testTimeout):
		t.Fatal("shutdown did not finish after the store settled")
	}
}

// A seek of another partition leaves the batch that the consumer took from the reader meanwhile.
func TestIggyConsumer_HandsOverABatchTakenWhileAnotherPartitionIsSought(t *testing.T) {
	client := newFakeClient()
	consumer := manualConsumer(t, client, 1, 2)
	read := client.nextRead(t)
	received := receiveInBackground(consumer)
	require.Eventually(t, func() bool { return waiting(consumer.reader) == 1 }, testTimeout, time.Millisecond)

	require.NoError(t, consumer.Seek(context.Background(), 2, iggcon.OffsetPollingStrategy(0)))
	read.answer(section(1, 0))

	result := <-received
	require.NoError(t, result.err)
	assert.Equal(t, uint32(1), result.message.PartitionID)
	assert.Equal(t, uint64(0), result.message.Checkpoint.Offset())
}

// The first batch that the reader reads after a seek reaches the consumer that waited during the seek.
func TestIggyConsumer_HandsOverTheBatchReadAfterASeekOfItsPartition(t *testing.T) {
	client := newFakeClient()
	consumer := manualConsumer(t, client, 1)
	stale := client.nextRead(t)
	received := receiveInBackground(consumer)
	require.Eventually(t, func() bool { return waiting(consumer.reader) == 1 }, testTimeout, time.Millisecond)

	require.NoError(t, consumer.Seek(context.Background(), 1, iggcon.OffsetPollingStrategy(5)))
	sought := client.nextRead(t)
	require.Equal(t, uint64(5), sought.targets[0].Strategy.Value)
	sought.answer(section(1, 5))
	stale.answer(section(1, 0))

	result := <-received
	require.NoError(t, result.err)
	assert.Equal(t, uint64(5), result.message.Checkpoint.Offset())
}

// Under OnRead a seek moves only after its store, so a failed seek leaves the
// messages that the consumer holds, and the consumer hands them over next.
func TestIggyConsumer_KeepsTheMessagesOfAPartitionWhoseSeekFailsUnderOnRead(t *testing.T) {
	client := newFakeClient()
	client.failedStores = 1
	consumer, err := NewIggyConsumer(context.Background(), client, identifier(t, 1), identifier(t, 2),
		iggcon.NewSingleConsumer(identifier(t, 3)), WithPartitions(1),
		WithPollOptions(withCommit(waitOneSecond, iggcon.OnReadCommit())), WithRetryInterval(testRetryInterval))
	require.NoError(t, err)
	t.Cleanup(func() { _ = consumer.Shutdown(context.Background()) })
	received := receiveInBackground(consumer)
	client.nextRead(t).answer(section(1, 0, 1))
	first := <-received
	require.NoError(t, first.err)
	require.Equal(t, uint64(0), first.message.Checkpoint.Offset())

	require.ErrorIs(t, consumer.Seek(context.Background(), 1, iggcon.OffsetPollingStrategy(10)), errStoreFailed)

	second := <-receiveInBackground(consumer)
	require.NoError(t, second.err)
	assert.Equal(t, uint64(1), second.message.Checkpoint.Offset(), "the consumer still holds the batch")
}

// A seek whose caller stopped waiting after its store was sent still moves,
// and then the consumer drops the messages of the partition that it holds.
func TestIggyConsumer_DropsTheHeldMessagesWhenASeekMovesAfterItsCallerStoppedWaitingUnderOnRead(t *testing.T) {
	client := newFakeClient()
	client.storeStarted = make(chan context.Context, 4)
	client.storeRelease = make(chan struct{})
	consumer, err := NewIggyConsumer(context.Background(), client, identifier(t, 1), identifier(t, 2),
		iggcon.NewSingleConsumer(identifier(t, 3)), WithPartitions(1),
		WithPollOptions(withCommit(waitOneSecond, iggcon.OnReadCommit())), WithRetryInterval(testRetryInterval))
	require.NoError(t, err)
	t.Cleanup(func() { _ = consumer.Shutdown(context.Background()) })
	received := receiveInBackground(consumer)
	client.nextRead(t).answer(section(1, 0, 1))
	require.NoError(t, (<-received).err)
	ctx, cancel := context.WithCancel(context.Background())
	sought := make(chan error, 1)
	go func() { sought <- consumer.Seek(ctx, 1, iggcon.OffsetPollingStrategy(3)) }()
	select {
	case <-client.storeStarted:
	case <-time.After(testTimeout):
		t.Fatal("the seek stored nothing")
	}
	cancel()
	require.ErrorIs(t, <-sought, context.Canceled)

	close(client.storeRelease)

	require.Eventually(t, func() bool {
		consumer.mu.Lock()
		defer consumer.mu.Unlock()
		return consumer.batch == nil
	}, testTimeout, 5*time.Millisecond, "the seek moves and drops the held message 1")
	received = receiveInBackground(consumer)
	require.Equal(t, []uint64{3}, client.serve(client.nextRead(t)))
	moved := <-received
	require.NoError(t, moved.err)
	assert.Equal(t, uint64(3), moved.message.Checkpoint.Offset())
}

// A handler that ends the context of Consume gets no further message of the batch.
func TestIggyConsumer_ConsumeEndsWhenItsContextEndsBetweenMessages(t *testing.T) {
	client := newFakeClient()
	consumer := manualConsumer(t, client, 1)
	client.nextRead(t).answer(section(1, 0, 1, 2))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var handled []uint64

	err := consumer.Consume(ctx, func(_ context.Context, message ReceivedMessage) error {
		handled = append(handled, message.Checkpoint.Offset())
		cancel()
		return nil
	})

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []uint64{0}, handled)
}

func TestIggyConsumer_MessagesEndsWhenItsContextEndsBetweenMessages(t *testing.T) {
	client := newFakeClient()
	consumer := autoConsumer(t, client, iggcon.CommitAfterDelivery)
	t.Cleanup(func() { _ = consumer.Shutdown(context.Background()) })
	client.nextRead(t).answer(section(1, 0, 1, 2))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var delivered []uint64
	var terminal error
	for message, err := range consumer.Messages(ctx) {
		if err != nil {
			terminal = err
			break
		}
		delivered = append(delivered, message.Checkpoint.Offset())
		cancel()
	}
	require.ErrorIs(t, terminal, context.Canceled)
	require.Equal(t, []uint64{0}, delivered)
	require.Eventually(t, func() bool {
		return len(client.recordedStores()) > 0
	}, testTimeout, time.Millisecond)
	require.Equal(t, []store{{1, 0}}, client.recordedStores())

	next := <-receiveInBackground(consumer)
	require.NoError(t, next.err)
	require.Equal(t, uint64(1), next.message.Checkpoint.Offset())
}

func manualConsumer(t *testing.T, client *fakeClient, partitions ...uint32) *IggyConsumer {
	t.Helper()
	consumer, err := NewIggyConsumer(context.Background(), client, identifier(t, 1), identifier(t, 2),
		iggcon.NewSingleConsumer(identifier(t, 3)), WithPartitions(partitions...), WithPollOptions(waitOneSecond),
		WithRetryInterval(testRetryInterval))
	require.NoError(t, err)
	t.Cleanup(func() { _ = consumer.Shutdown(context.Background()) })
	return consumer
}

type receivedOutcome struct {
	message ReceivedMessage
	err     error
}

// receiveInBackground starts a Next of consumer whose outcome arrives on the returned channel.
func receiveInBackground(consumer *IggyConsumer) <-chan receivedOutcome {
	received := make(chan receivedOutcome, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		message, err := consumer.Next(ctx)
		received <- receivedOutcome{message, err}
	}()
	return received
}

func TestIggyConsumer_RetainedBatchAfterPartitionRevocation(t *testing.T) {
	auto := iggcon.AutoCommit{
		Every: iggcon.CommitEvery{Kind: iggcon.CommitEveryMessages, Messages: 1000},
		After: iggcon.CommitAfterDelivery,
	}
	for _, policy := range []struct {
		name   string
		commit iggcon.CommitPolicy
	}{
		{"manual", iggcon.ManualCommit()},
		{"auto", iggcon.AutoCommitPolicy(auto)},
		{"on read", iggcon.OnReadCommit()},
	} {
		t.Run(policy.name, func(t *testing.T) {
			client := newFakeClient()
			client.assignments <- []uint32{1}
			consumer, err := NewIggyConsumer(context.Background(), client, identifier(t, 1), identifier(t, 2),
				iggcon.NewGroupConsumer(identifier(t, 9)), WithPollOptions(withCommit(waitOneSecond, policy.commit)),
				WithRetryInterval(testRetryInterval))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, consumer.Shutdown(context.Background())) })

			received := receiveInBackground(consumer)
			client.nextRead(t).answer(section(1, 0, 1))
			first := <-received
			require.NoError(t, first.err)
			require.Equal(t, uint32(1), first.message.PartitionID)
			require.Equal(t, uint64(0), first.message.Checkpoint.Offset())
			assign(t, client, consumer.reader, 2)

			if policy.commit.Kind == iggcon.CommitOnRead {
				second := <-receiveInBackground(consumer)
				require.NoError(t, second.err)
				require.Equal(t, uint32(1), second.message.PartitionID)
				require.Equal(t, uint64(1), second.message.Checkpoint.Offset())
				return
			}

			for {
				read := client.nextRead(t)
				if read.targets[0].PartitionId == 2 {
					read.answer(section(2, 0))
					break
				}
				read.answer()
			}
			second := <-receiveInBackground(consumer)
			require.NoError(t, second.err)
			require.Equal(t, uint32(2), second.message.PartitionID)
			require.Equal(t, uint64(0), second.message.Checkpoint.Offset())
			if policy.commit.Kind == iggcon.CommitAuto {
				require.EventuallyWithT(t, func(collect *assert.CollectT) {
					assert.Equal(collect, []store{{1, 0}}, client.recordedStores())
				}, testTimeout, 5*time.Millisecond)
			}
		})
	}
}

// An IggyConsumer still hands over a batch of an earlier assignment after its
// partition came back, since the server stored it, but the batch is no close
// point. Shutdown moves the offset back before the queued batch of the new
// assignment, under its owner.
func TestIggyConsumer_HandsOverABatchOfAnEarlierAssignmentWithoutMakingItTheClosePointUnderOnRead(t *testing.T) {
	client := newFakeClient()
	client.assignments <- []uint32{1, 2}
	consumer, err := NewIggyConsumer(context.Background(), client, identifier(t, 1), identifier(t, 2),
		iggcon.NewGroupConsumer(identifier(t, 9)), WithPollOptions(withCommit(waitOneSecond, iggcon.OnReadCommit())),
		WithRetryInterval(testRetryInterval))
	require.NoError(t, err)
	t.Cleanup(func() { _ = consumer.Shutdown(context.Background()) })
	go func() { client.nextRead(t).answer(section(1, 0), section(2, 4, 5)) }()
	message, err := consumer.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint32(1), message.PartitionID)
	assign(t, client, consumer.reader, 1)
	client.mu.Lock()
	client.offsets[2] = storedByOtherMember
	client.owners = map[uint32]uint64{2: returnedOwner}
	client.mu.Unlock()
	assign(t, client, consumer.reader, 1, 2)
	readsPartition(t, consumer.reader, 2)

	for _, offset := range []uint64{4, 5} {
		message, err = consumer.Next(context.Background())
		require.NoError(t, err)
		assert.Equal(t, offset, message.Message.Header.Offset, "the batch of the earlier assignment is handed over")
	}
	returned := section(2, 10, 11)
	returned.Context.OwnerGeneration = returnedOwner
	go func() { client.nextRead(t).answer(section(1, 1), returned) }()
	message, err = consumer.Next(context.Background())
	require.NoError(t, err)
	require.Equal(t, uint32(1), message.PartitionID)

	require.NoError(t, consumer.Shutdown(context.Background()))

	assert.Equal(t, []store{{2, 9}}, client.recordedStores())
}
