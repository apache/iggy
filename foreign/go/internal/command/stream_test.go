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
	"math"
	"reflect"
	"strings"
	"testing"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
)

func TestSerialize_TcpCreateStreamRequest(t *testing.T) {
	// Create a sample CreateStream
	request := CreateStream{
		Name: "test_stream",
	}

	// Serialize the request
	serialized, err := request.MarshalBinary()
	if err != nil {
		t.Errorf("Failed to serialize CreateStream: %v", err)
	}
	// Expected serialized bytes
	expectedNameLength := byte(11) // Length of "test_stream"
	expectedPayload := []byte("test_stream")

	// Check the length of the serialized bytes
	if len(serialized) != int(payloadOffset+len(request.Name)) {
		t.Errorf("Serialized length is incorrect. Expected: %d, Got: %d", payloadOffset+len(request.Name), len(serialized))
	}

	// Check the NameLength field
	if serialized[nameLengthOffset] != expectedNameLength {
		t.Errorf("NameLength is incorrect. Expected: %d, Got: %d", expectedNameLength, serialized[nameLengthOffset])
	}

	// Check the Payload field
	if !reflect.DeepEqual(serialized[payloadOffset:], expectedPayload) {
		t.Errorf("Payload is incorrect. Expected: %v, Got: %v", expectedPayload, serialized[payloadOffset:])
	}
}

func TestSerialize_UpdateStream(t *testing.T) {
	streamId, _ := iggcon.NewIdentifier("stream")
	name := "update_stream"
	request := UpdateStream{
		StreamId: streamId,
		Name:     &name,
	}

	serialized1, err := request.MarshalBinary()
	if err != nil {
		t.Errorf("Failed to serialize UpdateStream: %v", err)
	}

	expected := []byte{
		0x02,                               // Scope (stream)
		0x02,                               // StreamId Kind (StringId)
		0x06,                               // StreamId Length (6)
		0x73, 0x74, 0x72, 0x65, 0x61, 0x6D, // StreamId Value ("stream")
		0x00,                         // Reset count
		0x02, 0x04, 0x00, 0x00, 0x00, // key kind (String), key length (4)
		0x6E, 0x61, 0x6D, 0x65, // "name"
		0x02, 0x0D, 0x00, 0x00, 0x00, // value kind (String), value length (13)
		0x75, 0x70, 0x64, 0x61, 0x74, 0x65, 0x5F, 0x73, 0x74, 0x72, 0x65, 0x61, 0x6D, // "update_stream"
	}

	if !bytes.Equal(serialized1, expected) {
		t.Errorf("Test case 1 failed. \nExpected:\t%v\nGot:\t\t%v", expected, serialized1)
	}
	if request.Code() != UpdateResourceCode {
		t.Errorf("Code = %d, want the generic update %d", request.Code(), UpdateResourceCode)
	}
}

func TestStreamIdentifierCommandsMarshalBinary(t *testing.T) {
	numericID, err := iggcon.NewIdentifier(uint32(0x01020304))
	if err != nil {
		t.Fatal(err)
	}
	zeroID, err := iggcon.NewIdentifier(uint32(0))
	if err != nil {
		t.Fatal(err)
	}
	maxNumericID, err := iggcon.NewIdentifier(uint32(math.MaxUint32))
	if err != nil {
		t.Fatal(err)
	}
	namedID, err := iggcon.NewIdentifier("orders")
	if err != nil {
		t.Fatal(err)
	}
	maxNamedID, err := iggcon.NewIdentifier(strings.Repeat("s", 255))
	if err != nil {
		t.Fatal(err)
	}

	maxNamedWant := append([]byte{2, 255}, bytes.Repeat([]byte{'s'}, 255)...)

	for _, test := range []struct {
		name    string
		request Command
		code    Code
		want    []byte
	}{
		{"GetStream numeric", &GetStream{StreamId: numericID}, 200, []byte{1, 4, 4, 3, 2, 1}},
		{"GetStream numeric zero", &GetStream{StreamId: zeroID}, 200, []byte{1, 4, 0, 0, 0, 0}},
		{"GetStream numeric max", &GetStream{StreamId: maxNumericID}, 200, []byte{1, 4, 255, 255, 255, 255}},
		{"GetStream named", &GetStream{StreamId: namedID}, 200, []byte{2, 6, 'o', 'r', 'd', 'e', 'r', 's'}},
		{"GetStream named max length", &GetStream{StreamId: maxNamedID}, 200, maxNamedWant},
		{"DeleteStream numeric", &DeleteStream{StreamId: numericID}, 203, []byte{1, 4, 4, 3, 2, 1}},
		{"DeleteStream numeric zero", &DeleteStream{StreamId: zeroID}, 203, []byte{1, 4, 0, 0, 0, 0}},
		{"DeleteStream numeric max", &DeleteStream{StreamId: maxNumericID}, 203, []byte{1, 4, 255, 255, 255, 255}},
		{"DeleteStream named", &DeleteStream{StreamId: namedID}, 203, []byte{2, 6, 'o', 'r', 'd', 'e', 'r', 's'}},
		{"DeleteStream named max length", &DeleteStream{StreamId: maxNamedID}, 203, maxNamedWant},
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
