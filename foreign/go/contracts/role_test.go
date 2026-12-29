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
		input   byte
		want    ClusterNodeRole
		wantErr error
	}{
		{0, RoleLeader, nil},
		{1, RoleFollower, nil},
		{2, 0, ierror.ErrInvalidCommand},
	}
	for _, test := range tests {
		got, err := ClusterNodeRoleTryFrom(test.input)
		if !errors.Is(err, test.wantErr) {
			t.Errorf("ClusterNodeRoleTryFrom(%d) error = %v, want %v", test.input, err, test.wantErr)
		}
		if got != test.want {
			t.Errorf("ClusterNodeRoleTryFrom(%d) = %d, want %d", test.input, uint8(got), uint8(test.want))
		}
	}
}
func TestClusterNodeRole_BinaryRoundTrip(t *testing.T) {
	tests := []struct {
		role ClusterNodeRole
		want []byte
	}{
		{RoleLeader, []byte{0}},
		{RoleFollower, []byte{1}},
	}
	for _, test := range tests {
		data, err := test.role.MarshalBinary()
		if err != nil {
			t.Fatalf("MarshalBinary(%d) error = %v", uint8(test.role), err)
		}
		if !bytes.Equal(data, test.want) {
			t.Errorf("MarshalBinary(%d) = %v, want %v", uint8(test.role), data, test.want)
		}

		// Start with 255 so the test fails if UnmarshalBinary doesn't set the value.
		got := ClusterNodeRole(255)
		if err := got.UnmarshalBinary(data); err != nil {
			t.Fatalf("UnmarshalBinary(%v) error = %v", data, err)
		}
		if got != test.role {
			t.Errorf("UnmarshalBinary(%v) = %d, want %d", data, uint8(got), uint8(test.role))
		}
	}
}
func TestClusterNodeRole_UnmarshalBinaryRejectsInvalidInput(t *testing.T) {
	for _, data := range [][]byte{nil, {}, {2}} {
		var role ClusterNodeRole
		if err := role.UnmarshalBinary(data); !errors.Is(err, ierror.ErrInvalidCommand) {
			t.Errorf("UnmarshalBinary(%#v) error = %v, want %v", data, err, ierror.ErrInvalidCommand)
		}
	}
}
