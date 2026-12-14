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
	"errors"
	"testing"

	ierror "github.com/apache/iggy/foreign/go/errors"
)

func TestClusterNodeRoleTryFrom(t *testing.T) {
	tests := []struct {
		raw     byte
		want    ClusterNodeRole
		wantErr error
	}{
		{0, RoleLeader, nil},
		{1, RoleFollower, nil},
		{2, 0, ierror.ErrInvalidCommand},
	}
	for _, test := range tests {
		got, err := ClusterNodeRoleTryFrom(test.raw)
		if !errors.Is(err, test.wantErr) {
			t.Errorf("ClusterNodeRoleTryFrom(%d) error = %v, want %v", test.raw, err, test.wantErr)
		}
		if got != test.want {
			t.Errorf("ClusterNodeRoleTryFrom(%d) = %v, want %v", test.raw, got, test.want)
		}
	}
}

func TestClusterNodeRole_MarshalUnmarshalBinary(t *testing.T) {
	for _, role := range []ClusterNodeRole{RoleLeader, RoleFollower} {
		data, err := role.MarshalBinary()
		if err != nil {
			t.Fatalf("ClusterNodeRole(%d).MarshalBinary() error = %v", role, err)
		}
		var got ClusterNodeRole
		if err := got.UnmarshalBinary(data); err != nil {
			t.Fatalf("ClusterNodeRole.UnmarshalBinary(%v) error = %v", data, err)
		}
		if got != role {
			t.Errorf("round trip = %v, want %v", got, role)
		}
	}
}

func TestClusterNodeRole_UnmarshalBinaryErrors(t *testing.T) {
	var role ClusterNodeRole
	if err := role.UnmarshalBinary(nil); !errors.Is(err, ierror.ErrInvalidCommand) {
		t.Errorf("UnmarshalBinary(nil) error = %v, want %v", err, ierror.ErrInvalidCommand)
	}
	if err := role.UnmarshalBinary([]byte{2}); !errors.Is(err, ierror.ErrInvalidCommand) {
		t.Errorf("UnmarshalBinary([]byte{2}) error = %v, want %v", err, ierror.ErrInvalidCommand)
	}
}

func TestClusterNodeRole_String(t *testing.T) {
	tests := []struct {
		role ClusterNodeRole
		want string
	}{
		{RoleLeader, "leader"},
		{RoleFollower, "follower"},
		{ClusterNodeRole(2), "unknown"},
	}
	for _, test := range tests {
		if got := test.role.String(); got != test.want {
			t.Errorf("ClusterNodeRole(%d).String() = %q, want %q", test.role, got, test.want)
		}
	}
}
