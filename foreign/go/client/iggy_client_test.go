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

package client

import (
	"bytes"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
)

func TestClusterClientUsesWrappedTransport(t *testing.T) {
	var wrapper iggcon.ClusterClient = &IggyClient{Client: struct{ iggcon.Client }{}}

	_, err := wrapper.GetClusterMembersPage(t.Context(), iggcon.PageQuery{})
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("members without cluster support: %v", err)
	}
	if !strings.Contains(err.Error(), "ClusterClient") || !strings.Contains(err.Error(), "struct {") {
		t.Fatalf("members error should name ClusterClient and transport type: %v", err)
	}

	_, err = wrapper.GetClusterOperation(t.Context(), iggcon.ClusterOperationSelector{}, iggcon.PageQuery{})
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("operation without cluster support: %v", err)
	}
	if !strings.Contains(err.Error(), "ClusterClient") || !strings.Contains(err.Error(), "struct {") {
		t.Fatalf("operation error should name ClusterClient and transport type: %v", err)
	}

	_, err = wrapper.ActivateRelease(t.Context(), iggcon.ActivateRelease{})
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("mutation without cluster support: %v", err)
	}
	if !strings.Contains(err.Error(), "ClusterClient") || !strings.Contains(err.Error(), "struct {") {
		t.Fatalf("mutation error should name ClusterClient and transport type: %v", err)
	}
}

func TestWithLogger_Nil(t *testing.T) {
	cli, err := NewIggyClient(WithLogger(nil))
	if err != nil {
		t.Fatalf("unexpected error creating client: %v", err)
	}
	_ = cli
	opts := GetDefaultOptions()
	WithLogger(nil)(&opts)
	if opts.logger.Handler() != slog.DiscardHandler {
		t.Errorf("expected slog.DiscardHandler, got %v", opts.logger.Handler())
	}
}

func TestWithLogger_SetsClientLogger(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))

	cli, err := NewIggyClient(WithLogger(logger))
	if err != nil {
		t.Fatalf("unexpected error creating client: %v", err)
	}

	_ = cli
	opts := GetDefaultOptions()
	WithLogger(logger)(&opts)
	opts.logger.Info("probe message", "key", "value")

	output := buf.String()
	if !strings.Contains(output, "probe message") {
		t.Errorf("expected logger output to contain 'probe message', got: %q", output)
	}
	if !strings.Contains(output, "key=value") {
		t.Errorf("expected logger output to contain 'key=value', got: %q", output)
	}
}

func TestNewIggyClient_HeartbeatInterval(t *testing.T) {
	const documentedDefault = 5 * time.Second
	const custom = 250 * time.Millisecond
	tests := []struct {
		name    string
		options []Option
		want    time.Duration
	}{
		{name: "default", want: documentedDefault},
		{name: "tcp option", options: []Option{WithTcp(tcp.WithHeartbeatInterval(custom))}, want: custom},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cli, err := NewIggyClient(test.options...)
			if err != nil {
				t.Fatalf("unexpected error creating client: %v", err)
			}
			if got := tcpHeartbeatInterval(t, cli); got != test.want {
				t.Errorf("expected heartbeat interval %v, got %v", test.want, got)
			}
		})
	}
}

// An empty rack set in code is refused as soon as the client is created,
// while a client without the option has no rack.
func TestNewIggyClient_RefusesAnEmptyClientRack(t *testing.T) {
	if _, err := NewIggyClient(WithTcp(tcp.WithClientRack(""))); !errors.Is(err, ierror.ErrInvalidConfiguration) {
		t.Fatalf("NewIggyClient with an empty rack: %v, want ErrInvalidConfiguration", err)
	}
	for _, options := range [][]Option{nil, {WithTcp(tcp.WithClientRack("zone-a"))}} {
		if _, err := NewIggyClient(options...); err != nil {
			t.Fatalf("NewIggyClient: %v", err)
		}
	}
}

// tcpHeartbeatInterval reads the interval through reflection, because the tcp
// package keeps its configuration unexported.
func tcpHeartbeatInterval(t *testing.T, cli iggcon.Client) time.Duration {
	t.Helper()
	wrapper, ok := cli.(*IggyClient)
	if !ok {
		t.Fatalf("expected *IggyClient, got %T", cli)
	}
	transport, ok := wrapper.Client.(*tcp.IggyTcpClient)
	if !ok {
		t.Fatalf("expected *tcp.IggyTcpClient, got %T", wrapper.Client)
	}
	interval := reflect.ValueOf(transport).Elem().FieldByName("config").FieldByName("heartbeatInterval")
	if !interval.IsValid() {
		t.Fatal("tcp client has no config.heartbeatInterval field")
	}
	return time.Duration(interval.Int())
}

func TestWithPartitioner_ReachesTheTcpClientWhateverTheOptionOrder(t *testing.T) {
	partitioner := func(_, _ iggcon.Identifier, _ []iggcon.IggyMessage, _ uint32) (uint32, error) { return 0, nil }
	tests := []struct {
		name    string
		options []Option
		want    bool
	}{
		{name: "none", want: false},
		{name: "alone", options: []Option{WithPartitioner(partitioner)}, want: true},
		{name: "before WithTcp", options: []Option{WithPartitioner(partitioner), WithTcp(tcp.WithNoDelay(true))}, want: true},
		{name: "after WithTcp", options: []Option{WithTcp(tcp.WithNoDelay(true)), WithPartitioner(partitioner)}, want: true},
		{name: "only tcp.WithPartitioner", options: []Option{WithTcp(tcp.WithPartitioner(partitioner))}, want: true},
		{name: "nil before tcp.WithPartitioner", options: []Option{WithPartitioner(nil), WithTcp(tcp.WithPartitioner(partitioner))}, want: false},
		{name: "nil after tcp.WithPartitioner", options: []Option{WithTcp(tcp.WithPartitioner(partitioner)), WithPartitioner(nil)}, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cli, err := NewIggyClient(test.options...)
			if err != nil {
				t.Fatalf("unexpected error creating client: %v", err)
			}
			if got := tcpHasPartitioner(t, cli); got != test.want {
				t.Errorf("tcp client has a partitioner: %v, want %v", got, test.want)
			}
		})
	}
}

// tcpHasPartitioner reads the partitioner through reflection, because the tcp
// package keeps its configuration unexported.
func tcpHasPartitioner(t *testing.T, cli iggcon.Client) bool {
	t.Helper()
	transport, ok := cli.(*IggyClient).Client.(*tcp.IggyTcpClient)
	if !ok {
		t.Fatalf("expected *tcp.IggyTcpClient, got %T", cli.(*IggyClient).Client)
	}
	partitioner := reflect.ValueOf(transport).Elem().FieldByName("config").FieldByName("partitioner")
	if !partitioner.IsValid() {
		t.Fatal("tcp client has no config.partitioner field")
	}
	return !partitioner.IsNil()
}
