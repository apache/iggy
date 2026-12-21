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

package iggcon

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	ierror "github.com/apache/iggy/foreign/go/errors"
)

func TestClusterNodeRole_String(t *testing.T) {
	tests := []struct {
		role ClusterNodeRole
		want string
	}{
		{RoleLeader, "leader"},
		{RoleFollower, "follower"},
		{ClusterNodeRole(2), "unknown"},
		{ClusterNodeRole(255), "unknown"},
	}
	for _, test := range tests {
		if got := test.role.String(); got != test.want {
			t.Errorf("ClusterNodeRole(%d).String() = %q, want %q", uint8(test.role), got, test.want)
		}
		if got := fmt.Sprint(test.role); got != test.want {
			t.Errorf("fmt.Sprint(ClusterNodeRole(%d)) = %q, want %q", uint8(test.role), got, test.want)
		}
		r := test.role
		if got := fmt.Sprint(&r); got != test.want {
			t.Errorf("fmt.Sprint(&ClusterNodeRole(%d)) = %q, want %q", uint8(test.role), got, test.want)
		}
	}
}

func TestClusterNodeRoleTryFrom(t *testing.T) {
	tests := []struct {
		name    string
		input   byte
		want    ClusterNodeRole
		wantErr error
	}{
		{"leader", 0, RoleLeader, nil},
		{"follower", 1, RoleFollower, nil},
		{"invalid", 2, 0, ierror.ErrInvalidCommand},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ClusterNodeRoleTryFrom(test.input)
			if !errors.Is(err, test.wantErr) {
				t.Errorf("ClusterNodeRoleTryFrom(%d) error = %v, wantErr %v", test.input, err, test.wantErr)
			}
			if got != test.want {
				t.Errorf("ClusterNodeRoleTryFrom(%d) = %d, want %d", test.input, got, test.want)
			}
		})
	}
}

func TestClusterNodeRole_MarshalBinary(t *testing.T) {
	tests := []struct {
		name string
		role ClusterNodeRole
		want []byte
	}{
		{"leader", RoleLeader, []byte{0}},
		{"follower", RoleFollower, []byte{1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			role := test.role
			got, err := role.MarshalBinary()
			if err != nil {
				t.Fatalf("MarshalBinary() error = %v", err)
			}
			if !bytes.Equal(got, test.want) {
				t.Errorf("MarshalBinary() = %v, want %v", got, test.want)
			}

			var decoded ClusterNodeRole
			if err := decoded.UnmarshalBinary(got); err != nil {
				t.Fatalf("UnmarshalBinary(%v) error = %v", got, err)
			}
			if decoded != test.role {
				t.Errorf("UnmarshalBinary(%v) = %d, want %d", got, decoded, test.role)
			}
		})
	}
}

func TestClusterNodeRole_UnmarshalBinary(t *testing.T) {
	tests := []struct {
		name  string
		input []byte
	}{
		{"nil input", nil},
		{"empty input", []byte{}},
		{"invalid byte", []byte{2}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var role ClusterNodeRole
			if err := role.UnmarshalBinary(test.input); !errors.Is(err, ierror.ErrInvalidCommand) {
				t.Errorf("UnmarshalBinary(%v) error = %v, want %v", test.input, err, ierror.ErrInvalidCommand)
			}
		})
	}
}
