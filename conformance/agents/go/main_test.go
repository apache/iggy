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

package main

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	binaryserialization "github.com/apache/iggy/foreign/go/binary_serialization"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
)

// fakeClient is a client without a server. Its embedded Client is nil, so a
// test may reach only the methods below.
type fakeClient struct {
	iggcon.Client
	disconnects atomic.Int32
	closes      atomic.Int32
	sends       atomic.Int32
	// polled, when set, gets a value for each poll.
	polled chan struct{}
}

func (c *fakeClient) Disconnect() error {
	c.disconnects.Add(1)
	return nil
}

func (c *fakeClient) Close() error {
	c.closes.Add(1)
	return nil
}

func (c *fakeClient) SendMessages(context.Context, iggcon.Identifier, iggcon.Identifier, iggcon.Partitioning,
	[]iggcon.IggyMessage,
) (*iggcon.SendMessagesResponse, error) {
	c.sends.Add(1)
	return &iggcon.SendMessagesResponse{}, nil
}

// GetClient decodes the empty reply of a missing client, as the SDK does.
func (c *fakeClient) GetClient(context.Context, uint32) (*iggcon.ClientInfoDetails, error) {
	return binaryserialization.DeserializeClient(nil), nil
}

func (c *fakeClient) GetMe(context.Context) (*iggcon.ClientInfoDetails, error) {
	panic("a fault of the agent")
}

// PollMessages reads one message, whose checkpoint a position call can name.
func (c *fakeClient) PollMessages(context.Context, iggcon.Identifier, iggcon.Identifier, uint32, iggcon.Consumer,
	iggcon.PollingStrategy, iggcon.PollOptions,
) (*iggcon.PolledMessage, error) {
	if c.polled != nil {
		c.polled <- struct{}{}
	}
	return &iggcon.PolledMessage{MessageCount: 1, Messages: []iggcon.IggyMessage{{}}}, nil
}

func TestReadLines_HandsOverEachLineWholeAndSkipsBlankOnes(t *testing.T) {
	long := strings.Repeat("x", 3<<20)
	input := "first\n\n" + long + "\n \r\nlast"
	var lines []string
	err := readLines(strings.NewReader(input), func(line []byte) { lines = append(lines, string(line)) })
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"first\n", long + "\n", "last"}
	if len(lines) != len(want) {
		t.Fatalf("got %d lines, want %d", len(lines), len(want))
	}
	for index := range want {
		if lines[index] != want[index] {
			t.Fatalf("line %d has %d bytes, want %d", index, len(lines[index]), len(want[index]))
		}
	}
}

func TestReadTurns_RunNoReadThatWasCancelledBeforeItsTurn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	turns := newReadTurns()
	// The select of a free turn and an ended context picks one at random.
	for range 1000 {
		answer := turns.run(ctx, func(context.Context) reply {
			t.Fatal("a cancelled read ran")
			return reply{}
		})
		if answer.err == nil {
			t.Fatalf("a cancelled read answered %+v", answer)
		}
	}
}

func TestReadTurns_DrainCancelsTheReadThatRunsAndWaitsForIt(t *testing.T) {
	turns := newReadTurns()
	running := make(chan struct{})
	var ended atomic.Bool
	go turns.run(context.Background(), func(ctx context.Context) reply {
		close(running)
		<-ctx.Done()
		// The SDK can still hand over a message after the cancel.
		time.Sleep(50 * time.Millisecond)
		ended.Store(true)
		return result(nil)
	})
	<-running
	turns.drain()
	if !ended.Load() {
		t.Fatal("drain returned while a read still ran")
	}
	answer := turns.run(context.Background(), func(context.Context) reply {
		t.Fatal("a read ran after the drain")
		return reply{}
	})
	if answer.err == nil {
		t.Fatalf("a read after the drain answered %+v", answer)
	}
}

func TestAgent_ARequestOfAnEarlierTestReachesNoEntityOfTheNextTest(t *testing.T) {
	a := newAgent()
	earlier := a.callScope()
	background, cancel := context.WithCancel(earlier)
	defer cancel()
	a.clients["client0"] = &fakeClient{}
	a.cancelCalls()
	a.reset()
	next := &fakeClient{}
	a.clients["client0"] = next

	// The goroutine of a background call of the earlier test can run only
	// now, after the reset and the create of the next test.
	if answer := a.call(background, "client0", "disconnect", json.RawMessage(`{}`), ""); answer.err == nil {
		t.Errorf("a cancelled disconnect answered %+v", answer)
	}
	for _, req := range []request{
		{Op: "close", Entity: "client0"},
		{Op: "start", Task: "task0", Entity: "client0", Method: "disconnect"},
	} {
		if answer := a.handle(earlier, req); answer.failure == "" {
			t.Errorf("a %s of the earlier test answered %+v", req.Op, answer)
		}
	}
	if next.disconnects.Load() != 0 || next.closes.Load() != 0 {
		t.Fatalf("the earlier test disconnected %d and closed %d clients of the next test",
			next.disconnects.Load(), next.closes.Load())
	}
	if len(a.tasks) != 0 {
		t.Fatalf("the earlier test started the tasks %v", a.tasks)
	}
}

func TestAgent_AnswersAMessagesKeyThatTheSDKRefusesWithAnSDKError(t *testing.T) {
	a := newAgent()
	sender := &fakeClient{}
	a.clients["client0"] = sender
	for _, key := range []string{"", strings.Repeat("k", 256), strings.Repeat("k", 255)} {
		args, err := json.Marshal(map[string]any{
			"stream_id": "orders", "topic_id": "events",
			"partitioning": map[string]string{"messages_key": key},
			"messages":     []map[string]string{{"payload": "x"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		answer := a.call(a.callScope(), "client0", "send_messages", args, "")
		if len(key) == 255 {
			if answer.err != nil || answer.failure != "" || sender.sends.Load() != 1 {
				t.Errorf("a key of 255 bytes answered %+v", answer)
			}
			continue
		}
		if answer.err == nil || answer.err.Code != 0 || answer.err.Message == "" {
			t.Errorf("a key of %d bytes answered %+v, want the SDK error", len(key), answer)
		}
	}
}

func TestAgent_AnswersAPanicInsideTheSDKWithCodeZero(t *testing.T) {
	a := newAgent()
	a.clients["client0"] = &fakeClient{}
	answer := a.call(a.callScope(), "client0", "get_client", json.RawMessage(`{"client_id": 7}`), "")
	if answer.err == nil || answer.err.Code != 0 || !strings.HasPrefix(answer.err.Message, "panic: ") {
		t.Fatalf("a panic inside the SDK answered %+v", answer)
	}
}

func TestAgent_LetsAPanicOfTheAgentItselfGoOn(t *testing.T) {
	a := newAgent()
	a.clients["client0"] = &fakeClient{}
	value := func() (value any) {
		defer func() { value = recover() }()
		a.call(a.callScope(), "client0", "get_me", nil, "")
		return nil
	}()
	if value != "a fault of the agent" {
		t.Fatalf("the call ended with %v, want the panic of the agent", value)
	}
}

func TestAgent_KeepsAPollOnlyWhenItsAnswerIsTaken(t *testing.T) {
	a := newAgent()
	scope := a.callScope()
	first := &fakeClient{polled: make(chan struct{}, 1)}
	a.clients["client0"] = first
	poll := json.RawMessage(`{"stream_id": "orders", "topic_id": "events", "partition_id": 0, ` +
		`"strategy": {"offset": 0}, "count": 1}`)
	start := func(task string) *task {
		answer := a.handle(scope, request{Op: "start", Task: task, Entity: "client0", Method: "poll_messages", Args: poll})
		if answer.failure != "" {
			t.Fatalf("the start of %s answered %+v", task, answer)
		}
		// The poll reads the first client before the test closes it.
		<-first.polled
		return a.tasks[task]
	}
	kept := func() bool {
		_, found, err := a.checkpoint(scope, "client0", 0)
		if err != nil {
			t.Fatal(err)
		}
		return found
	}

	cancelled := start("task0")
	a.handle(scope, request{Op: "cancel", Task: "task0"})
	<-cancelled.done
	if kept() {
		t.Fatal("a cancelled poll changed the checkpoint")
	}

	start("task1")
	a.handle(scope, request{Op: "await", Task: "task1"})
	if !kept() {
		t.Fatal("an awaited poll left no checkpoint")
	}

	start("task2")
	a.handle(scope, request{Op: "close", Entity: "client0"})
	a.clients["client0"] = &fakeClient{}
	a.handle(scope, request{Op: "await", Task: "task2"})
	if kept() {
		t.Fatal("the poll of a closed client reached a new client of the same name")
	}
}
