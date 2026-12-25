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
	"strings"
	"testing"

	ierror "github.com/apache/iggy/foreign/go/errors"
)

func TestNewHeaderKey_LengthLimits(t *testing.T) {
	tests := []struct {
		name   string
		length int
		valid  bool
	}{
		{"empty key", 0, false},
		{"1-byte key", 1, true},
		{"255-byte key", 255, true},
		{"256-byte key", 256, false},
	}

	for _, tt := range tests {
		t.Run("string/"+tt.name, func(t *testing.T) {
			input := strings.Repeat("a", tt.length)
			key, err := NewHeaderKeyString(input)
			if !tt.valid {
				if !errors.Is(err, ierror.ErrInvalidHeaderKey) {
					t.Fatalf("want %v, got %v", ierror.ErrInvalidHeaderKey, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewHeaderKeyString(%q): want no error, got %v", input, err)
			}
			if key.Kind != String {
				t.Errorf("Kind: want %v, got %v", String, key.Kind)
			}
			if !bytes.Equal(key.Value, []byte(input)) {
				t.Errorf("Value: want %q, got %q", input, key.Value)
			}
		})
		t.Run("raw/"+tt.name, func(t *testing.T) {
			input := bytes.Repeat([]byte("a"), tt.length)
			key, err := NewHeaderKeyRaw(input)
			if !tt.valid {
				if !errors.Is(err, ierror.ErrInvalidHeaderKey) {
					t.Fatalf("want %v, got %v", ierror.ErrInvalidHeaderKey, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("NewHeaderKeyRaw(%q): want no error, got %v", input, err)
			}
			if key.Kind != Raw {
				t.Errorf("Kind: want %v, got %v", Raw, key.Kind)
			}
			if !bytes.Equal(key.Value, input) {
				t.Errorf("Value: want %v, got %v", input, key.Value)
			}
		})
	}
}

func TestNewHeaderKeyInt32(t *testing.T) {
	key := NewHeaderKeyInt32(-2)
	want := []byte{0xFE, 0xFF, 0xFF, 0xFF}
	if key.Kind != Int32 {
		t.Errorf("NewHeaderKeyInt32(-2): want %v, got %v", Int32, key.Kind)
	}
	if !bytes.Equal(key.Value, want) {
		t.Errorf("NewHeaderKeyInt32(-2): want %X, got %X", want, key.Value)
	}
}
