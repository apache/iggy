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

package command

import (
	"bytes"
	"encoding/binary"
	"testing"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
)

// The live TCP client uses VSR login; this covers only the legacy command's wire format.
func TestLegacyLoginUserMarshalBinary(t *testing.T) {
	versionSuffix := binary.LittleEndian.AppendUint32(nil, uint32(len(iggcon.Version)))
	versionSuffix = append(versionSuffix, iggcon.Version...)
	versionSuffix = binary.LittleEndian.AppendUint32(versionSuffix, 0)

	for _, test := range []struct {
		name    string
		request Command
		code    Code
		want    []byte
	}{
		{
			name:    "default credentials",
			request: &LoginUser{Username: "iggy", Password: "iggy"},
			code:    38,
			want:    append([]byte{4, 'i', 'g', 'g', 'y', 4, 'i', 'g', 'g', 'y'}, versionSuffix...),
		},
		{
			name:    "distinct username and password lengths",
			request: &LoginUser{Username: "alice", Password: "secret!"},
			code:    38,
			want:    append([]byte{5, 'a', 'l', 'i', 'c', 'e', 7, 's', 'e', 'c', 'r', 'e', 't', '!'}, versionSuffix...),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := test.request.Code(); got != test.code {
				t.Fatalf("command code = %d, want %d", got, test.code)
			}
			got, err := test.request.MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, test.want) {
				t.Fatalf("command body = % x, want % x", got, test.want)
			}
		})
	}
}

// The live TCP client uses VSR login; this covers only the legacy command's wire format.
func TestLegacyLoginWithPersonalAccessTokenMarshalBinary(t *testing.T) {
	request := &LoginWithPersonalAccessToken{Token: "abc123"}
	if got := request.Code(); got != 44 {
		t.Fatalf("LoginWithPersonalAccessToken code = %d, want 44", got)
	}

	got, err := request.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{6, 'a', 'b', 'c', '1', '2', '3'}
	if !bytes.Equal(got, want) {
		t.Fatalf("LoginWithPersonalAccessToken body = %v, want %v", got, want)
	}
}

func TestLogoutUserMarshalBinary(t *testing.T) {
	request := &LogoutUser{}
	if got := request.Code(); got != 39 {
		t.Fatalf("LogoutUser code = %d, want 39", got)
	}

	got, err := request.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("LogoutUser body = %v, want empty", got)
	}
}
