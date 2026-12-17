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

package common

import (
	"context"
	"strings"
	"testing"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
)

type readableStreams struct {
	iggcon.Client
	names map[string]bool
	// missing names the streams that do not exist.
	missing map[string]bool
}

func (c *readableStreams) GetStream(_ context.Context, id iggcon.Identifier) (*iggcon.StreamDetails, error) {
	name, err := id.String()
	if err != nil {
		return nil, err
	}
	if c.missing[name] {
		return nil, nil
	}
	if !c.names[name] {
		return nil, ierror.ErrUnauthorized
	}
	return &iggcon.StreamDetails{}, nil
}

func TestEnsureNoAccessFailsWhenANeighbourStreamIsReadable(t *testing.T) {
	tenants := []Tenant{
		{ID: 1, Stream: "tenant_1_stream", User: "tenant_1_producer"},
		{ID: 2, Stream: "tenant_2_stream", User: "tenant_2_producer"},
	}
	refused := &readableStreams{names: map[string]bool{"tenant_1_stream": true}}
	if err := EnsureNoAccess(t.Context(), refused, tenants[0], tenants); err != nil {
		t.Fatalf("a tenant refused its neighbour's stream should pass the check: %v", err)
	}

	leaky := &readableStreams{names: map[string]bool{"tenant_1_stream": true, "tenant_2_stream": true}}
	err := EnsureNoAccess(t.Context(), leaky, tenants[0], tenants)
	if err == nil {
		t.Fatal("a tenant that can read its neighbour's stream must fail the check")
	}
	if !strings.Contains(err.Error(), "should have refused") || !strings.Contains(err.Error(), "tenant_2_stream") {
		t.Fatalf("the failure should name the readable stream, got %v", err)
	}
}

func TestEnsureNoAccessFailsWhenANeighbourStreamIsMissing(t *testing.T) {
	tenants := []Tenant{
		{ID: 1, Stream: "tenant_1_stream", User: "tenant_1_producer"},
		{ID: 2, Stream: "tenant_2_stream", User: "tenant_2_producer"},
	}
	missing := &readableStreams{
		names:   map[string]bool{"tenant_1_stream": true},
		missing: map[string]bool{"tenant_2_stream": true},
	}
	err := EnsureNoAccess(t.Context(), missing, tenants[0], tenants)
	if err == nil {
		t.Fatal("a missing neighbour stream proves no refusal, so the check must fail")
	}
	if !strings.Contains(err.Error(), "does not exist") || !strings.Contains(err.Error(), "tenant_2_stream") {
		t.Fatalf("the failure should name the missing stream, got %v", err)
	}
}

// knownUsers reads a user that it does not hold as no user and no error, as
// the SDK does for a missing user.
type knownUsers struct {
	iggcon.Client
	names   map[string]bool
	created []string
}

func (c *knownUsers) GetUser(_ context.Context, id iggcon.Identifier) (*iggcon.UserInfoDetails, error) {
	name, err := id.String()
	if err != nil {
		return nil, err
	}
	if !c.names[name] {
		return nil, nil
	}
	return &iggcon.UserInfoDetails{}, nil
}

func (c *knownUsers) CreateUser(_ context.Context, username, _ string, _ iggcon.UserStatus,
	_ *iggcon.Permissions, _ *iggcon.UserOptions,
) (*iggcon.UserInfoDetails, error) {
	c.created = append(c.created, username)
	return &iggcon.UserInfoDetails{}, nil
}

func TestEnsureUserCreatesAMissingUser(t *testing.T) {
	users := &knownUsers{}
	if err := EnsureUser(t.Context(), users, "tenant_1_producer", "producer-password", nil); err != nil {
		t.Fatalf("a missing user should be created: %v", err)
	}
	if len(users.created) != 1 || users.created[0] != "tenant_1_producer" {
		t.Fatalf("created %v, want the missing user", users.created)
	}
}
