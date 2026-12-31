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

// The conformance agent of the Go SDK. It reads JSON requests from stdin,
// calls the SDK and writes one JSON answer per request to stdout. It never
// judges a result. See conformance/README.md for the protocol.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/apache/iggy/foreign/go/client"
	"github.com/apache/iggy/foreign/go/client/reader"
	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
)

const protocolVersion = 1

var capabilities = []string{
	"reader", "consumer", "resolve_operation", "abandon_operation", "raw_command",
	"raw_command_replica", "describe_options", "metadata_changes", "connection_info",
	"cluster_metadata", "cluster_scaling", "wire_operation_ids", "client_rack",
}

type request struct {
	ID     uint64          `json:"id"`
	Op     string          `json:"op"`
	Kind   string          `json:"kind"`
	Entity string          `json:"entity"`
	Method string          `json:"method"`
	Args   json.RawMessage `json:"args"`
	SaveAs string          `json:"save_as"`
	Task   string          `json:"task"`
}

type agentError struct {
	Code        uint32   `json:"code"`
	OperationID *wireU64 `json:"operation_id,omitempty"`
	PartitionID *uint32  `json:"partition_id,omitempty"`
	Message     string   `json:"message,omitempty"`
}

// reply is exactly one of a result, an SDK error, an unsupported call and a
// failure of the agent itself. The answer to an await also carries the time
// from the start of its task to the end.
type reply struct {
	result      any
	err         *agentError
	unsupported string
	failure     string
	elapsed     *time.Duration
	// polled is the batch of a poll_messages call, which keepPoll makes the
	// last poll of its client when the orchestrator takes this answer.
	polled *polledBatch
}

// polledBatch is the batch that a poll_messages call of a client read.
type polledBatch struct {
	entity string
	client iggcon.Client
	batch  *iggcon.PolledMessage
}

func result(value any) reply { return reply{result: value} }

func unsupported(format string, args ...any) reply {
	return reply{unsupported: fmt.Sprintf(format, args...)}
}

func failure(format string, args ...any) reply {
	return reply{failure: fmt.Sprintf(format, args...)}
}

// cancelled is the answer for a request that a cancel or a reset ended.
func cancelled(err error) reply {
	return failure("the call was cancelled: %v", err)
}

// sdkError is the answer for an error of the SDK. An error that carries no
// Iggy code is code 0, which no IggyError has, so the test fails and the
// skip list can name the divergence.
func sdkError(err error) reply {
	var iggyError ierror.IggyError
	if !errors.As(err, &iggyError) {
		return reply{err: &agentError{Code: 0, Message: err.Error()}}
	}
	answer := &agentError{Code: uint32(iggyError.Code()), Message: err.Error()}
	var uncertain ierror.OperationUncertain
	var blocked ierror.LaneBlocked
	var notRetained ierror.OperationNotRetained
	var partitionBlocked ierror.PartitionLaneBlocked
	var fetchUncertain ierror.FetchProgressUncertain
	switch {
	case errors.As(err, &partitionBlocked):
		answer.OperationID = (*wireU64)(&partitionBlocked.OperationID)
		answer.PartitionID = &partitionBlocked.PartitionID
	case errors.As(err, &uncertain):
		answer.OperationID = (*wireU64)(&uncertain.OperationID)
	case errors.As(err, &blocked):
		answer.OperationID = (*wireU64)(&blocked.OperationID)
	case errors.As(err, &notRetained):
		answer.OperationID = (*wireU64)(&notRetained.OperationID)
	case errors.As(err, &fetchUncertain):
		answer.OperationID = (*wireU64)(&fetchUncertain.OperationID)
	}
	var readError *reader.ReadError
	if answer.PartitionID == nil && errors.As(err, &readError) && readError.PartitionID != nil {
		answer.PartitionID = readError.PartitionID
	}
	return reply{err: answer}
}

// argumentError is the answer for arguments that do not become SDK values.
// The SDK refuses some of them itself, such as an empty name, and that is an
// answer of the SDK.
func argumentError(err error) reply {
	var refusal ierror.IggyError
	if errors.As(err, &refusal) {
		return sdkError(err)
	}
	return failure("arguments: %v", err)
}

// sdkPackages is the prefix of the function names of the SDK.
const sdkPackages = "github.com/apache/iggy/foreign/go/"

// answerSDKPanic, deferred by a call, answers a panic inside the SDK as an SDK
// error without an Iggy code, so that the agent keeps running. A panic of the
// agent itself goes on.
func answerSDKPanic(answer *reply) {
	value := recover()
	if value == nil {
		return
	}
	if !panickedInSDK() {
		panic(value)
	}
	*answer = sdkError(fmt.Errorf("panic: %v", value))
}

// panickedInSDK reports whether the panic that runs started in the SDK: the
// first frame below the panic that belongs to the SDK or to the agent decides.
// Frames of the runtime and of the standard library do not count.
func panickedInSDK() bool {
	callers := make([]uintptr, 64)
	frames := runtime.CallersFrames(callers[:runtime.Callers(0, callers)])
	panicking := false
	for {
		frame, more := frames.Next()
		switch {
		case frame.Function == "runtime.gopanic":
			panicking = true
		case panicking && strings.HasPrefix(frame.Function, sdkPackages):
			return true
		case panicking && strings.HasPrefix(frame.Function, "main."):
			return false
		}
		if !more {
			return false
		}
	}
}

func (r reply) line(id uint64) map[string]any {
	line := map[string]any{"id": id}
	if r.elapsed != nil {
		line["elapsed_ms"] = r.elapsed.Milliseconds()
	}
	switch {
	case r.err != nil:
		line["error"] = r.err
	case r.unsupported != "":
		line["unsupported"] = r.unsupported
	case r.failure != "":
		line["failure"] = r.failure
	default:
		line["result"] = r.result
	}
	return line
}

type output struct {
	mu      sync.Mutex
	encoder *json.Encoder
}

func (o *output) write(line any) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.encoder.Encode(line); err != nil {
		slog.Error("cannot write an answer", "error", err)
	}
}

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	out := &output{encoder: json.NewEncoder(os.Stdout)}
	out.write(map[string]any{"hello": map[string]any{
		"sdk":          "go",
		"sdk_version":  iggcon.Version,
		"protocol":     protocolVersion,
		"transports":   []string{"tcp"},
		"capabilities": capabilities,
	}})

	agent := newAgent()
	var running sync.WaitGroup
	err := readLines(os.Stdin, func(line []byte) {
		var req request
		if err := json.Unmarshal(line, &req); err != nil {
			slog.Error("cannot read a request", "error", err)
			return
		}
		// A reset cancels every call that still runs, as agent rule 5 asks.
		if req.Op == "reset" {
			agent.cancelCalls()
		}
		scope := agent.callScope()
		// Each request runs on its own goroutine, so a long call never delays
		// a reset or a cancellation behind it.
		running.Add(1)
		go func() {
			defer running.Done()
			out.write(agent.handle(scope, req).line(req.ID))
		}()
	})
	if err != nil {
		slog.Error("cannot read stdin", "error", err)
	}
	agent.cancelCalls()
	agent.reset()
	running.Wait()
}

// readLines calls handle with each line of input that is not blank. A line
// has no length limit, as in the orchestrator, which writes and reads lines
// without one. JSON escapes make the request of a valid message up to six
// times as long as the message.
func readLines(input io.Reader, handle func(line []byte)) error {
	lines := bufio.NewReader(input)
	for {
		line, err := lines.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			handle(line)
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

type task struct {
	cancel context.CancelFunc
	done   chan reply
}

// readTurns admits one read of a reader or a consumer at a time, and ends the
// reads when the entity closes.
type readTurns struct {
	turn chan struct{}
	// closing ends when the entity closes, and every read of the entity
	// with it.
	closing     context.Context
	cancelReads context.CancelFunc
}

func newReadTurns() *readTurns {
	closing, cancelReads := context.WithCancel(context.Background())
	return &readTurns{turn: make(chan struct{}, 1), closing: closing, cancelReads: cancelReads}
}

// run calls read in its turn, with a context that also ends when the entity
// closes. A read that is cancelled before its turn never calls read.
func (t *readTurns) run(ctx context.Context, read func(context.Context) reply) reply {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	unwatch := context.AfterFunc(t.closing, stop)
	defer unwatch()
	select {
	case t.turn <- struct{}{}:
	case <-ctx.Done():
		return sdkError(ctx.Err())
	}
	defer func() { <-t.turn }()
	// A select with two ready cases picks one at random, and AfterFunc ends
	// ctx on a goroutine of its own. So a read that a cancel, a reset or a
	// close ended can still win the turn. The SDK would hand it a batch that
	// it already holds, which no caller then gets.
	if err := ctx.Err(); err != nil {
		return sdkError(err)
	}
	if err := t.closing.Err(); err != nil {
		return sdkError(err)
	}
	return read(ctx)
}

// drain cancels the reads of the entity and waits for the one that runs. It
// keeps the turn, so no read runs after it.
func (t *readTurns) drain() {
	t.cancelReads()
	t.turn <- struct{}{}
}

type readerEntity struct {
	turns  *readTurns
	reader *reader.PartitionReader
}

type consumerEntity struct {
	turns    *readTurns
	consumer *reader.IggyConsumer
}

type agent struct {
	mu sync.Mutex
	// scope is the context of every request since the last reset. A reset
	// cancels it under mu. A request checks its scope under mu before it
	// looks up or adds an entity or a task by name, so a request of an
	// earlier test never reaches a name that the next test made again.
	scope       context.Context
	cancelScope context.CancelFunc
	clients     map[string]iggcon.Client
	readers     map[string]*readerEntity
	consumers   map[string]*consumerEntity
	tasks       map[string]*task
	// polls is the last poll_messages answer of each client that the
	// orchestrator took: the answer of a call, or of the await of a started
	// call. The SDK makes a checkpoint only from a read, so a position call
	// names a message of it.
	polls map[string]*iggcon.PolledMessage
}

func newAgent() *agent {
	scope, cancelScope := context.WithCancel(context.Background())
	return &agent{
		scope:       scope,
		cancelScope: cancelScope,
		clients:     map[string]iggcon.Client{},
		readers:     map[string]*readerEntity{},
		consumers:   map[string]*consumerEntity{},
		tasks:       map[string]*task{},
		polls:       map[string]*iggcon.PolledMessage{},
	}
}

// callScope is the context of the calls that start now.
func (a *agent) callScope() context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.scope
}

// cancelCalls cancels every call and task that runs, and gives the next
// calls a new scope.
func (a *agent) cancelCalls() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cancelScope()
	a.scope, a.cancelScope = context.WithCancel(context.Background())
}

func (a *agent) handle(scope context.Context, req request) reply {
	switch req.Op {
	case "create":
		if req.Kind != "client" {
			return unsupported("creating a %s with create", req.Kind)
		}
		return a.createClient(scope, req.Entity, req.Args)
	case "call":
		answer := a.call(scope, req.Entity, req.Method, req.Args, req.SaveAs)
		a.keepPoll(answer)
		return answer
	case "start":
		ctx, cancel := context.WithCancel(scope)
		started := &task{cancel: cancel, done: make(chan reply, 1)}
		err := a.inScope(scope, func() {
			if previous, ok := a.tasks[req.Task]; ok {
				previous.cancel()
			}
			a.tasks[req.Task] = started
		})
		if err != nil {
			cancel()
			return cancelled(err)
		}
		go func() {
			began := time.Now()
			answer := a.call(ctx, req.Entity, req.Method, req.Args, "")
			elapsed := time.Since(began)
			answer.elapsed = &elapsed
			started.done <- answer
		}()
		return result(nil)
	case "await":
		running, err := a.takeTask(scope, req.Task)
		if err != nil {
			return cancelled(err)
		}
		if running == nil {
			return failure("no task %q", req.Task)
		}
		answer := <-running.done
		running.cancel()
		a.keepPoll(answer)
		return answer
	case "cancel":
		running, err := a.takeTask(scope, req.Task)
		if err != nil {
			return cancelled(err)
		}
		if running == nil {
			return failure("no task %q", req.Task)
		}
		running.cancel()
		return result(nil)
	case "close":
		if err := a.close(scope, req.Entity); err != nil {
			return cancelled(err)
		}
		return result(nil)
	case "reset":
		a.reset()
		return result(nil)
	default:
		return failure("unknown op %q", req.Op)
	}
}

type createClientArgs struct {
	Transport string `json:"transport"`
	Address   string `json:"address"`
	Login     *struct {
		Username string `json:"username"`
		Password string `json:"password"`
	} `json:"login"`
	Rack *string `json:"rack"`
}

func (a *agent) createClient(ctx context.Context, entity string, raw json.RawMessage) reply {
	var args createClientArgs
	if err := decode(raw, &args); err != nil {
		return failure("create arguments: %v", err)
	}
	if args.Transport != "tcp" {
		return unsupported("the %s transport", args.Transport)
	}
	options := []tcp.Option{tcp.WithServerAddress(args.Address)}
	if args.Rack != nil {
		options = append(options, tcp.WithClientRack(*args.Rack))
	}
	created, err := client.NewIggyClient(client.WithTcp(options...))
	if err != nil {
		return sdkError(err)
	}
	if err = created.Connect(ctx); err != nil {
		_ = created.Close()
		return sdkError(err)
	}
	if args.Login != nil {
		if _, err = created.LoginUser(ctx, args.Login.Username, args.Login.Password); err != nil {
			_ = created.Close()
			return sdkError(err)
		}
	}
	return a.keep(ctx, func() { a.clients[entity] = created }, created.Close)
}

// keep registers an entity that the call of ctx made. A reset cancels ctx
// under the same lock, so it either finds the entity and closes it, or the
// entity is closed here. None of them reaches the next test.
func (a *agent) keep(ctx context.Context, register func(), closeEntity func() error) reply {
	err := a.inScope(ctx, register)
	if err == nil {
		return result(nil)
	}
	if closeErr := closeEntity(); closeErr != nil {
		slog.Warn("cannot close the entity of a cancelled call", "error", closeErr)
	}
	return cancelled(err)
}

// inScope calls change under the lock of the entities and tasks, unless ctx
// has ended. A reset ends the scope of its test under the same lock.
func (a *agent) inScope(ctx context.Context, change func()) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	change()
	return nil
}

// keepPoll makes the batch of answer the last poll of its client, while the
// entity still names that client. A cancel takes its task away, so no await
// keeps the batch of a cancelled poll, and the batch of a closed client does
// not reach a new client of the same name.
func (a *agent) keepPoll(answer reply) {
	if answer.polled == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.clients[answer.polled.entity] == answer.polled.client {
		a.polls[answer.polled.entity] = answer.polled.batch
	}
}

func (a *agent) client(ctx context.Context, entity string) (iggcon.Client, error) {
	var found iggcon.Client
	err := a.inScope(ctx, func() { found = a.clients[entity] })
	return found, err
}

func (a *agent) reader(ctx context.Context, entity string) (*readerEntity, error) {
	var found *readerEntity
	err := a.inScope(ctx, func() { found = a.readers[entity] })
	return found, err
}

func (a *agent) consumer(ctx context.Context, entity string) (*consumerEntity, error) {
	var found *consumerEntity
	err := a.inScope(ctx, func() { found = a.consumers[entity] })
	return found, err
}

// checkpoint is the checkpoint of the message at index of the last poll of
// the client entity, or false when that poll has no such message.
func (a *agent) checkpoint(ctx context.Context, entity string, index uint32) (iggcon.Checkpoint, bool, error) {
	var polled *iggcon.PolledMessage
	if err := a.inScope(ctx, func() { polled = a.polls[entity] }); err != nil || polled == nil {
		return iggcon.Checkpoint{}, false, err
	}
	checkpoint, found := polled.CheckpointAt(int(index))
	return checkpoint, found, nil
}

func (a *agent) takeTask(scope context.Context, name string) (*task, error) {
	var running *task
	err := a.inScope(scope, func() {
		running = a.tasks[name]
		delete(a.tasks, name)
	})
	return running, err
}

// close closes the entity named entity for a request of scope. It drains the
// reads of a reader or a consumer first: IggyConsumer.Shutdown counts the
// last message that Next handed over, so a message that a read hands over
// after it would stay uncounted, and the next consumer of the group would
// get it again.
func (a *agent) close(scope context.Context, entity string) error {
	var partitionReader *readerEntity
	var groupConsumer *consumerEntity
	var closing iggcon.Client
	err := a.inScope(scope, func() {
		partitionReader = a.readers[entity]
		delete(a.readers, entity)
		groupConsumer = a.consumers[entity]
		delete(a.consumers, entity)
		closing = a.clients[entity]
		delete(a.clients, entity)
		delete(a.polls, entity)
	})
	if err != nil {
		return err
	}
	if groupConsumer != nil {
		groupConsumer.turns.drain()
		if err := groupConsumer.consumer.Shutdown(context.Background()); err != nil {
			slog.Warn("cannot shut down a consumer", "entity", entity, "error", err)
		}
	}
	if partitionReader != nil {
		partitionReader.turns.drain()
		if err := partitionReader.reader.Close(context.Background()); err != nil {
			slog.Warn("cannot close a reader", "entity", entity, "error", err)
		}
	}
	if closing != nil {
		if err := closing.Close(); err != nil {
			slog.Warn("cannot close a client", "entity", entity, "error", err)
		}
	}
	return nil
}

func (a *agent) reset() {
	a.mu.Lock()
	tasks := a.tasks
	a.tasks = map[string]*task{}
	a.polls = map[string]*iggcon.PolledMessage{}
	entities := make([]string, 0, len(a.readers)+len(a.consumers)+len(a.clients))
	for entity := range a.readers {
		entities = append(entities, entity)
	}
	for entity := range a.consumers {
		entities = append(entities, entity)
	}
	for entity := range a.clients {
		entities = append(entities, entity)
	}
	a.mu.Unlock()
	for _, running := range tasks {
		running.cancel()
	}
	for _, entity := range entities {
		// Background never ends, so this close never fails.
		_ = a.close(context.Background(), entity)
	}
}
