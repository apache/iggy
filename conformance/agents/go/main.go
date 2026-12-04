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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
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
	"cluster_metadata", "wire_operation_ids",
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
}

func result(value any) reply { return reply{result: value} }

func unsupported(format string, args ...any) reply {
	return reply{unsupported: fmt.Sprintf(format, args...)}
}

func failure(format string, args ...any) reply {
	return reply{failure: fmt.Sprintf(format, args...)}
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
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 1024*1024), 256*1024*1024)
	var running sync.WaitGroup
	for scanner.Scan() {
		var req request
		if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
			slog.Error("cannot read a request", "error", err)
			continue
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
	}
	if err := scanner.Err(); err != nil {
		slog.Error("cannot read stdin", "error", err)
	}
	agent.cancelCalls()
	agent.reset()
	running.Wait()
}

type task struct {
	cancel context.CancelFunc
	done   chan reply
}

// turn admits one read of an entity at a time. A read that is cancelled while
// it waits for its turn leaves at once.
type turn chan struct{}

func (t turn) enter(ctx context.Context) error {
	select {
	case t <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t turn) leave() { <-t }

type readerEntity struct {
	turn   turn
	reader *reader.PartitionReader
}

type consumerEntity struct {
	turn     turn
	consumer *reader.IggyConsumer
}

type agent struct {
	mu sync.Mutex
	// scope is the context of every call and task since the last reset. A
	// reset cancels it.
	scope       context.Context
	cancelScope context.CancelFunc
	clients     map[string]iggcon.Client
	readers     map[string]*readerEntity
	consumers   map[string]*consumerEntity
	tasks       map[string]*task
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
		return a.call(scope, req.Entity, req.Method, req.Args, req.SaveAs)
	case "start":
		ctx, cancel := context.WithCancel(scope)
		started := &task{cancel: cancel, done: make(chan reply, 1)}
		a.mu.Lock()
		if previous, ok := a.tasks[req.Task]; ok {
			previous.cancel()
		}
		a.tasks[req.Task] = started
		a.mu.Unlock()
		go func() {
			began := time.Now()
			answer := a.call(ctx, req.Entity, req.Method, req.Args, "")
			elapsed := time.Since(began)
			answer.elapsed = &elapsed
			started.done <- answer
		}()
		return result(nil)
	case "await":
		running := a.takeTask(req.Task)
		if running == nil {
			return failure("no task %q", req.Task)
		}
		answer := <-running.done
		running.cancel()
		return answer
	case "cancel":
		running := a.takeTask(req.Task)
		if running == nil {
			return failure("no task %q", req.Task)
		}
		running.cancel()
		return result(nil)
	case "close":
		a.close(req.Entity)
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
}

func (a *agent) createClient(ctx context.Context, entity string, raw json.RawMessage) reply {
	var args createClientArgs
	if err := decode(raw, &args); err != nil {
		return failure("create arguments: %v", err)
	}
	if args.Transport != "tcp" {
		return unsupported("the %s transport", args.Transport)
	}
	created, err := client.NewIggyClient(client.WithTcp(tcp.WithServerAddress(args.Address)))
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
	a.mu.Lock()
	cancelled := ctx.Err()
	if cancelled == nil {
		register()
	}
	a.mu.Unlock()
	if cancelled == nil {
		return result(nil)
	}
	if err := closeEntity(); err != nil {
		slog.Warn("cannot close the entity of a cancelled call", "error", err)
	}
	return failure("the call was cancelled: %v", cancelled)
}

func (a *agent) client(entity string) iggcon.Client {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.clients[entity]
}

func (a *agent) reader(entity string) *readerEntity {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.readers[entity]
}

func (a *agent) consumer(entity string) *consumerEntity {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.consumers[entity]
}

func (a *agent) takeTask(name string) *task {
	a.mu.Lock()
	defer a.mu.Unlock()
	running := a.tasks[name]
	delete(a.tasks, name)
	return running
}

func (a *agent) close(entity string) {
	a.mu.Lock()
	partitionReader := a.readers[entity]
	delete(a.readers, entity)
	groupConsumer := a.consumers[entity]
	delete(a.consumers, entity)
	closing := a.clients[entity]
	delete(a.clients, entity)
	a.mu.Unlock()
	if groupConsumer != nil {
		if err := groupConsumer.consumer.Shutdown(context.Background()); err != nil {
			slog.Warn("cannot shut down a consumer", "entity", entity, "error", err)
		}
	}
	if partitionReader != nil {
		if err := partitionReader.reader.Close(context.Background()); err != nil {
			slog.Warn("cannot close a reader", "entity", entity, "error", err)
		}
	}
	if closing != nil {
		if err := closing.Close(); err != nil {
			slog.Warn("cannot close a client", "entity", entity, "error", err)
		}
	}
}

func (a *agent) reset() {
	a.mu.Lock()
	tasks := a.tasks
	a.tasks = map[string]*task{}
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
		a.close(entity)
	}
}
