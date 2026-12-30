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

package binaryserialization

import (
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
)

func buildFetchPayload(payloadBody []byte) []byte {
	buf := binary.LittleEndian.AppendUint32(nil, 1)
	buf = binary.LittleEndian.AppendUint64(buf, 0)
	buf = binary.LittleEndian.AppendUint32(buf, 1)
	buf = append(buf, make([]byte, iggcon.PartitionContextSize)...)
	return appendBatchRecord(buf, 0, 0, 0, batchFrame{payload: payloadBody})
}

func TestDeserializeFetchMessages_ReturnsPayloadAsStored(t *testing.T) {
	body := []byte("hello world")
	payload := buildFetchPayload(body)

	result, err := DeserializeFetchMessagesResponse(payload)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result.Messages) != 1 {
		t.Fatalf("expected 1 message, got %d", len(result.Messages))
	}
	if string(result.Messages[0].Payload) != "hello world" {
		t.Errorf("payload = %q, want %q", result.Messages[0].Payload, "hello world")
	}
}

func TestDeserializeFetchMessages_EmptyPayload(t *testing.T) {
	result, err := DeserializeFetchMessagesResponse([]byte{})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result.Messages) != 0 {
		t.Fatalf("expected 0 messages, got %d", len(result.Messages))
	}
}

func encodeStream(id uint32, createdAt uint64, topicsCount uint32, sizeBytes, messagesCount uint64, name string) []byte {
	return encodeStreamWithOptions(id, createdAt, topicsCount, sizeBytes, messagesCount, name, nil, nil)
}

// encodeStreamWithOptions appends the explicit and derived options blocks,
// each behind its u32 length prefix.
func encodeStreamWithOptions(id uint32, createdAt uint64, topicsCount uint32, sizeBytes, messagesCount uint64, name string, explicit, derived []byte) []byte {
	nameBytes := []byte(name)
	buf := make([]byte, streamFixedSize+len(nameBytes))
	binary.LittleEndian.PutUint32(buf[0:4], id)
	binary.LittleEndian.PutUint64(buf[4:12], createdAt)
	binary.LittleEndian.PutUint32(buf[12:16], topicsCount)
	binary.LittleEndian.PutUint64(buf[16:24], sizeBytes)
	binary.LittleEndian.PutUint64(buf[24:32], messagesCount)
	buf[32] = byte(len(nameBytes))
	copy(buf[33:], nameBytes)
	for _, block := range [][]byte{explicit, derived} {
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(block)))
		buf = append(buf, block...)
	}
	return buf
}

func assertStream(t *testing.T, label string, got iggcon.Stream, wantId uint32, wantCreatedAt uint64, wantTopicsCount uint32, wantSizeBytes, wantMessagesCount uint64, wantName string) {
	t.Helper()
	if got.Id != wantId {
		t.Errorf("%s.Id = %d, want %d", label, got.Id, wantId)
	}
	if got.CreatedAt != wantCreatedAt {
		t.Errorf("%s.CreatedAt = %d, want %d", label, got.CreatedAt, wantCreatedAt)
	}
	if got.TopicsCount != wantTopicsCount {
		t.Errorf("%s.TopicsCount = %d, want %d", label, got.TopicsCount, wantTopicsCount)
	}
	if got.SizeBytes != wantSizeBytes {
		t.Errorf("%s.SizeBytes = %d, want %d", label, got.SizeBytes, wantSizeBytes)
	}
	if got.MessagesCount != wantMessagesCount {
		t.Errorf("%s.MessagesCount = %d, want %d", label, got.MessagesCount, wantMessagesCount)
	}
	if got.Name != wantName {
		t.Errorf("%s.Name = %q, want %q", label, got.Name, wantName)
	}
}

func TestDeserializeToStream_SingleStream(t *testing.T) {
	payload := encodeStream(42, 1_710_000_000, 5, 2048, 100, "my-stream")

	stream, readBytes, err := DeserializeToStream(payload, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if readBytes != len(payload) {
		t.Fatalf("readBytes = %d, want %d", readBytes, len(payload))
	}
	assertStream(t, "stream", stream, 42, 1_710_000_000, 5, 2048, 100, "my-stream")
}

func TestDeserializeToStream_TruncatedHeader(t *testing.T) {
	payload := make([]byte, streamFixedSize-1)
	_, _, err := DeserializeToStream(payload, 0)
	if err == nil {
		t.Fatal("expected error for truncated header, got nil")
	}
}

func TestDeserializeToStream_TruncatedName(t *testing.T) {
	buf := make([]byte, streamFixedSize)
	buf[32] = 10
	_, _, err := DeserializeToStream(buf, 0)
	if err == nil {
		t.Fatal("expected error for truncated name, got nil")
	}
}

func TestDeserializeToStream_TruncatedOptions(t *testing.T) {
	full := encodeStream(1, 100, 0, 0, 0, "s")
	for cut := 1; cut <= 8; cut++ {
		_, _, err := DeserializeToStream(full[:len(full)-cut], 0)
		if err == nil {
			t.Fatalf("expected error for options prefix cut by %d bytes, got nil", cut)
		}
	}
}

func TestDeserializeToStream_WithOptions(t *testing.T) {
	options := iggcon.GetHeadersBytes([]iggcon.HeaderEntry{{
		Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte("future_key")},
		Value: iggcon.HeaderValue{Kind: iggcon.String, Value: []byte("value")},
	}})
	derived := iggcon.GetHeadersBytes([]iggcon.HeaderEntry{{
		Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte("encryption_key_source")},
		Value: iggcon.HeaderValue{Kind: iggcon.String, Value: []byte("server")},
	}})
	payload := encodeStreamWithOptions(7, 500, 0, 0, 0, "with-options", options, derived)

	stream, readBytes, err := DeserializeToStream(payload, 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if readBytes != len(payload) {
		t.Fatalf("readBytes = %d, want %d", readBytes, len(payload))
	}
	value, ok := stream.Options["future_key"]
	if !ok {
		t.Fatalf("Options = %v, want key %q", stream.Options, "future_key")
	}
	if value.Kind != iggcon.String || string(value.Value) != "value" {
		t.Errorf("Options[future_key] = %+v, want String %q", value, "value")
	}
	if _, explicit := stream.Options["encryption_key_source"]; explicit {
		t.Errorf("Options = %v, a derived key must stay out of the explicit map", stream.Options)
	}
	if source, ok := stream.EncryptionKeySource(); !ok || source != iggcon.StreamEncryptionSourceServer {
		t.Errorf("EncryptionKeySource = %q, %t, want %q from the derived block", source, ok, iggcon.StreamEncryptionSourceServer)
	}
}

func TestReadLengthPrefixed_RejectsALengthPastTheBuffer(t *testing.T) {
	// 0xFFFFFFFF is the case a 64-bit-only reading of the guard misses: where
	// int is 32 bits it converts to -1, and without the negative branch the
	// remaining-bytes check passes and the slice panics.
	lengths := []uint32{0x7FFFFFFF, 0x80000000, 0xFFFFFFFF}
	for _, length := range lengths {
		payload := binary.LittleEndian.AppendUint32(nil, length)
		payload = append(payload, "value"...)

		block, consumed, err := readLengthPrefixed(payload, 0, "field")
		if err == nil {
			t.Errorf("length 0x%X: expected an error, got block %v consuming %d bytes",
				length, block, consumed)
		}
	}
}

func TestDeserializeToStream_RejectsAnOptionsLengthPastTheBuffer(t *testing.T) {
	for _, prefix := range []string{"explicit", "derived"} {
		payload := encodeStream(1, 100, 0, 0, 0, "s")
		offset := len(payload) - 4
		if prefix == "explicit" {
			offset -= 4
		}
		binary.LittleEndian.PutUint32(payload[offset:], 0xFFFFFFFF)

		if _, _, err := DeserializeToStream(payload, 0); err == nil {
			t.Fatalf("expected an error for a %s options length of 0xFFFFFFFF, got nil", prefix)
		}
	}
}

func TestDeserializeStreamsPage_Empty(t *testing.T) {
	page, err := DeserializeStreamsPage(streamsPage())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(page.Items) != 0 || page.Next != nil {
		t.Fatalf("expected an empty last page, got %d streams and next %v", len(page.Items), page.Next)
	}
}

func TestDeserializeStreamsPage_MultipleStreams(t *testing.T) {
	payload := streamsPage(
		encodeStream(1, 100, 2, 512, 50, "stream-one"),
		encodeStream(2, 200, 0, 0, 0, "s2"),
		encodeStream(3, 300, 1, 1024, 10, "third"),
	)

	page, err := DeserializeStreamsPage(payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	streams := page.Items
	if len(streams) != 3 {
		t.Fatalf("expected 3 streams, got %d", len(streams))
	}

	assertStream(t, "stream[0]", streams[0], 1, 100, 2, 512, 50, "stream-one")
	assertStream(t, "stream[1]", streams[1], 2, 200, 0, 0, 0, "s2")
	assertStream(t, "stream[2]", streams[2], 3, 300, 1, 1024, 10, "third")
}

func TestDeserializeStreamsPage_CorruptedPayload(t *testing.T) {
	good := encodeStream(1, 100, 0, 0, 0, "ok")
	truncated := make([]byte, streamFixedSize-5)

	_, err := DeserializeStreamsPage(streamsPage(good, truncated))
	if !errors.Is(err, ierror.ErrInvalidFormat) {
		t.Fatalf("expected ErrInvalidFormat for corrupted payload, got %v", err)
	}
}

// Regression test for issue #3130: payloads > 64KB produced corrupted
// stream lists because no bounds checking was performed.
func TestDeserializeStreamsPage_LargePayloadOver64KB(t *testing.T) {
	const targetSize = 70_000
	var encoded [][]byte
	var size int
	var id uint32

	for size < targetSize {
		id++
		name := fmt.Sprintf("stream-with-a-longer-name-for-padding-%d", id)
		stream := encodeStream(id, uint64(id)*1000, id%10, uint64(id)*512, uint64(id)*5, name)
		encoded = append(encoded, stream)
		size += len(stream)
	}
	payload := streamsPage(encoded...)

	if len(payload) <= 1<<16 {
		t.Fatalf("payload size %d is not > 64KB; increase stream count or name length", len(payload))
	}

	page, err := DeserializeStreamsPage(payload)
	if err != nil {
		t.Fatalf("unexpected error deserializing %d-byte payload: %v", len(payload), err)
	}

	streams := page.Items
	if uint32(len(streams)) != id {
		t.Fatalf("expected %d streams, got %d", id, len(streams))
	}

	for i, s := range streams {
		expectedId := uint32(i + 1)
		expectedName := fmt.Sprintf("stream-with-a-longer-name-for-padding-%d", expectedId)
		assertStream(t, fmt.Sprintf("stream[%d]", i), s,
			expectedId, uint64(expectedId)*1000, expectedId%10,
			uint64(expectedId)*512, uint64(expectedId)*5, expectedName)
	}
}

func TestDeserializeStreamsPage_MaxLengthName(t *testing.T) {
	name := make([]byte, 255)
	for i := range name {
		name[i] = 'a' + byte(i%26)
	}
	payload := streamsPage(encodeStream(1, 999, 3, 4096, 200, string(name)))

	page, err := DeserializeStreamsPage(payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	streams := page.Items
	if len(streams) != 1 {
		t.Fatalf("expected 1 stream, got %d", len(streams))
	}
	if streams[0].Name != string(name) {
		t.Errorf("Name length = %d, want 255", len(streams[0].Name))
	}
}

// streamsPage frames encoded streams as the last page of a GetStreams reply:
// no next cursor, then the count.
func streamsPage(streams ...[]byte) []byte {
	payload := binary.LittleEndian.AppendUint32([]byte{0}, uint32(len(streams)))
	for _, stream := range streams {
		payload = append(payload, stream...)
	}
	return payload
}

func TestBoundedCapacity_CapsDeclaredCount(t *testing.T) {
	tests := []struct {
		name        string
		declared    uint32
		remaining   int
		minItemSize int
		want        int
	}{
		{"declared below what fits", 2, 10 * topicMinimumSize, topicMinimumSize, 2},
		{"declared above what fits", 1 << 31, 3 * topicMinimumSize, topicMinimumSize, 3},
		{"nothing left to read", 1 << 31, 0, topicMinimumSize, 0},
		{"zero item size", 1 << 31, 1024, 0, 0},
	}
	for _, test := range tests {
		got := boundedCapacity(test.declared, test.remaining, test.minItemSize)
		if got != test.want {
			t.Errorf("%s: boundedCapacity(%d, %d, %d) = %d, want %d",
				test.name, test.declared, test.remaining, test.minItemSize, got, test.want)
		}
	}
}

func TestDeserializeStream_LyingTopicsCountDoesNotPreallocate(t *testing.T) {
	// A u32 topics count with no topics behind it: the decode must fail on the
	// missing element rather than reserve a slice for the declared count.
	payload := encodeStream(1, 100, 1<<31, 0, 0, "s")

	if _, err := DeserializeStream(payload); err == nil {
		t.Fatal("expected error for topics count with no elements, got nil")
	}
}

func TestDeserializeAccessTokens_ReadsExpiryAsMicroseconds(t *testing.T) {
	const expiryMicros = 1_792_000_000_123_456
	appendToken := func(payload []byte, name string, expiry uint64) []byte {
		payload = append(payload, byte(len(name)))
		payload = append(payload, name...)
		return binary.LittleEndian.AppendUint64(payload, expiry)
	}
	payload := appendToken(appendToken(nil, "never", 0), "expiring", expiryMicros)

	tokens, err := DeserializeAccessTokens(payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(tokens) != 2 {
		t.Fatalf("got %d tokens, want 2: %+v", len(tokens), tokens)
	}
	if tokens[0].Name != "never" || tokens[0].Expiry != nil {
		t.Errorf("token without expiry decoded as %s expiring at %v, want never with no expiry", tokens[0].Name, tokens[0].Expiry)
	}
	if tokens[1].Name != "expiring" || tokens[1].Expiry == nil || !tokens[1].Expiry.Equal(time.UnixMicro(expiryMicros)) {
		t.Errorf("token with expiry decoded as %s expiring at %v, want expiring at %v", tokens[1].Name, tokens[1].Expiry, time.UnixMicro(expiryMicros))
	}
}

func TestDeserializeAccessTokens_EmptyPayloadIsAnEmptyList(t *testing.T) {
	tokens, err := DeserializeAccessTokens(nil)
	if err != nil {
		t.Fatalf("a user without tokens got error %v, want an empty list", err)
	}
	if len(tokens) != 0 {
		t.Fatalf("got %+v, want no tokens", tokens)
	}
}

func TestMapClientInfo(t *testing.T) {
	address := "127.0.0.1:50000"
	clientInfo := func(code byte) []byte {
		payload := binary.LittleEndian.AppendUint32(nil, 7)
		payload = binary.LittleEndian.AppendUint32(payload, 1)
		payload = append(payload, code)
		payload = binary.LittleEndian.AppendUint32(payload, uint32(len(address)))
		payload = append(payload, address...)
		payload = binary.LittleEndian.AppendUint32(payload, 0)

		return payload
	}

	// The literals pin the strings each code decodes to.
	tests := []struct {
		name     string
		payload  []byte
		position int
		want     string
		wantErr  error
	}{
		{"valid TCP", clientInfo(1), 0, "tcp", nil},
		{"valid QUIC", clientInfo(2), 0, "quic", nil},
		{"valid WebSocket", clientInfo(4), 0, "ws", nil},
		{"valid IPC", clientInfo(5), 0, "ipc", nil},
		{"unknown transport", clientInfo(3), 0, "Unknown", nil},
		{"negative position", clientInfo(1), -1, "", ierror.ErrInvalidFormat},
		{"out of bounds position", clientInfo(1), 1_000_000_000, "", ierror.ErrInvalidFormat},
		{"position at end of payload", clientInfo(1), len(clientInfo(1)), "", ierror.ErrInvalidFormat},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, readBytes, err := MapClientInfo(tt.payload, tt.position)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("MapClientInfo(%x) error = %v, wanted %v", tt.payload, err, tt.wantErr)
			}
			if client.Transport != tt.want {
				t.Errorf("MapClientInfo(%x) transport = %q, want %q", tt.payload, client.Transport, tt.want)
			}
			if readBytes != len(tt.payload) && tt.wantErr == nil {
				t.Errorf("read %d bytes, want %d", readBytes, len(tt.payload))
			}
		})
	}
}

func TestDeserializeClients(t *testing.T) {
	type testCase struct {
		name    string
		payload []byte
		want    []iggcon.ClientInfo
		wantErr error
	}

	client := func(id uint32) []byte {
		buf := binary.LittleEndian.AppendUint32(nil, id)
		buf = binary.LittleEndian.AppendUint32(buf, id)
		buf = append(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 9)
		buf = append(buf, []byte("123456789")...)
		buf = binary.LittleEndian.AppendUint32(buf, 0)
		return buf
	}

	multiClients := func() []byte {
		buf := client(1)
		buf = append(buf, client(2)...)
		buf = append(buf, client(3)...)
		return buf
	}()

	tests := []testCase{
		{
			name:    "empty payload",
			payload: []byte{},
			want:    []iggcon.ClientInfo{},
			wantErr: nil,
		},
		{
			name:    "one client",
			payload: client(1),
			want: []iggcon.ClientInfo{
				{
					ID:                  1,
					UserID:              1,
					Transport:           string(iggcon.Tcp),
					Address:             "123456789",
					ConsumerGroupsCount: 0,
				},
			},
			wantErr: nil,
		},
		{
			name:    "multiple clients",
			payload: multiClients,
			want: []iggcon.ClientInfo{
				{
					ID:                  1,
					UserID:              1,
					Transport:           string(iggcon.Tcp),
					Address:             "123456789",
					ConsumerGroupsCount: 0,
				},
				{
					ID:                  2,
					UserID:              2,
					Transport:           string(iggcon.Tcp),
					Address:             "123456789",
					ConsumerGroupsCount: 0,
				},
				{
					ID:                  3,
					UserID:              3,
					Transport:           string(iggcon.Tcp),
					Address:             "123456789",
					ConsumerGroupsCount: 0,
				},
			},
			wantErr: nil,
		},
	}

	for cut := 2*len(client(1)) + 1; cut < len(multiClients); cut++ {
		tests = append(tests, testCase{
			name:    fmt.Sprintf("truncated to %d bytes", cut),
			payload: multiClients[:cut:cut],
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DeserializeClients(tt.payload)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("DeserializeClients(%x) error = %v, want error %v", tt.payload, err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("DeserializeClients(%x) = %v, want %v", tt.payload, got, tt.want)
			}
		})
	}
}

func TestDeserializeClient(t *testing.T) {
	type testCase struct {
		name    string
		payload []byte
		want    *iggcon.ClientInfoDetails
		wantErr error
	}

	client := func(id uint32, consumerGroups uint32, addressLen uint32) []byte {
		buf := binary.LittleEndian.AppendUint32(nil, id)
		buf = binary.LittleEndian.AppendUint32(buf, id)
		buf = append(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, addressLen)
		buf = append(buf, []byte("123456789")...)
		buf = binary.LittleEndian.AppendUint32(buf, consumerGroups)
		return buf
	}

	clientWithConsumerGroup := func() []byte {
		buf := client(1, 3, 9)
		// group 1
		buf = binary.LittleEndian.AppendUint32(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 1)
		// group 2
		buf = binary.LittleEndian.AppendUint32(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 2)
		// group 3
		buf = binary.LittleEndian.AppendUint32(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 3)
		return buf
	}()

	tests := []testCase{
		{
			name:    "valid without groups",
			payload: client(1, 0, 9),
			want: &iggcon.ClientInfoDetails{
				ClientInfo: iggcon.ClientInfo{
					ID:                  1,
					UserID:              1,
					Transport:           string(iggcon.Tcp),
					Address:             "123456789",
					ConsumerGroupsCount: 0,
				},
				ConsumerGroups: []iggcon.ConsumerGroupInfo{},
			},
			wantErr: nil,
		},
		{
			name:    "valid with groups",
			payload: clientWithConsumerGroup,
			want: &iggcon.ClientInfoDetails{
				ClientInfo: iggcon.ClientInfo{
					ID:                  1,
					UserID:              1,
					Transport:           string(iggcon.Tcp),
					Address:             "123456789",
					ConsumerGroupsCount: 3,
				},
				ConsumerGroups: []iggcon.ConsumerGroupInfo{
					{
						StreamId: 1,
						TopicId:  1,
						GroupId:  1,
					},
					{
						StreamId: 1,
						TopicId:  1,
						GroupId:  2,
					},
					{
						StreamId: 1,
						TopicId:  1,
						GroupId:  3,
					},
				},
			},
			wantErr: nil,
		},
		{
			name:    "address length larger than payload",
			payload: client(1, 0, ^uint32(0)),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name:    "payload larger than address length",
			payload: client(1, 0, 1),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name:    "group count larger than payload",
			payload: client(1, 1, 9),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name: "trailing bytes",
			payload: func() []byte {
				buf := client(1, 0, 9)
				buf = append(buf, []byte{0, 1}...)
				return buf
			}(),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
	}

	for cut := 1; cut < len(clientWithConsumerGroup); cut++ {
		tests = append(tests, testCase{
			name:    fmt.Sprintf("truncated to %d bytes", cut),
			payload: clientWithConsumerGroup[:cut:cut],
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DeserializeClient(tt.payload)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("DeserializeClient(%x) error = %v, want error %v", tt.payload, err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("DeserializeClient(%x) = %v, want %v", tt.payload, got, tt.want)
			}
		})
	}
}

func TestDeserializeLogInResponse(t *testing.T) {
	type testCase struct {
		name    string
		payload []byte
		want    *iggcon.IdentityInfo
		wantErr error
	}

	valid := binary.LittleEndian.AppendUint32(nil, 123)

	tests := []testCase{
		{
			name:    "valid response",
			payload: valid,
			want: &iggcon.IdentityInfo{
				UserId: 123,
			},
			wantErr: nil,
		},
		{
			name:    "nil response",
			payload: nil,
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name:    "empty response",
			payload: []byte{},
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name: "trailing bytes",
			payload: func() []byte {
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint16(buf, 123)
				return buf
			}(),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
	}

	for cut := 1; cut < len(valid); cut++ {
		tests = append(tests, testCase{
			name:    fmt.Sprintf("truncated to %d bytes", cut),
			payload: valid[:cut:cut],
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DeserializeLogInResponse(tt.payload)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("DeserializeLogInResponse(%x) error = %v, want error %v", tt.payload, err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("DeserializeLogInResponse(%x) = %v, want %v", tt.payload, got, tt.want)
			}
		})
	}
}

func TestDeserializeOffset(t *testing.T) {
	type testCase struct {
		name    string
		payload []byte
		want    *iggcon.ConsumerOffsetInfo
		wantErr error
	}

	validPayload := func() []byte {
		buf := binary.LittleEndian.AppendUint32(nil, 1)
		buf = binary.LittleEndian.AppendUint64(buf, 200)
		buf = binary.LittleEndian.AppendUint64(buf, 10)
		return buf
	}()

	validOffset := &iggcon.ConsumerOffsetInfo{PartitionId: 1, CurrentOffset: 200, StoredOffset: 10}

	tests := []testCase{
		{
			name:    "trailing bytes",
			payload: binary.LittleEndian.AppendUint16(slices.Clone(validPayload), 123),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name:    "valid offset",
			payload: slices.Clone(validPayload),
			want:    validOffset,
			wantErr: nil,
		},
		{
			name:    "nil payload",
			payload: nil,
			want:    nil,
			wantErr: nil,
		},
		{
			name:    "empty payload",
			payload: []byte{},
			want:    nil,
			wantErr: nil,
		},
	}

	for cut := 1; cut < len(validPayload); cut++ {
		tests = append(tests, testCase{
			name:    fmt.Sprintf("truncated to %d bytes", cut),
			payload: validPayload[:cut:cut],
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DeserializeOffset(tt.payload)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("DeserializeOffset(%x) error = %v, want error %v", tt.payload, err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("DeserializeOffset(%x) = %v, want %v", tt.payload, got, tt.want)
			}
		})
	}
}

func TestDeserializeUser(t *testing.T) {
	type testCase struct {
		name    string
		payload []byte
		want    *iggcon.UserInfoDetails
		wantErr error
	}

	const createdAt uint64 = 1710000000000000

	header := func() []byte {
		buf := binary.LittleEndian.AppendUint32(nil, 1)
		buf = binary.LittleEndian.AppendUint64(buf, createdAt)
		buf = append(buf, 1)
		buf = append(buf, byte(len("test")))
		buf = append(buf, []byte("test")...)
		buf = binary.LittleEndian.AppendUint32(buf, 0)
		buf = binary.LittleEndian.AppendUint32(buf, 0)
		return buf
	}()

	user := iggcon.UserInfo{
		Id:             1,
		CreatedAt:      createdAt,
		Username:       "test",
		Status:         iggcon.Active,
		Options:        nil,
		DerivedOptions: nil,
	}

	noPermissions := []byte{0, 0, 0, 0}
	withPermissions := []byte{1, 1, 1, 1, 1, 1, 1, 1, 0, 1, 0}

	permissionsLength := 11

	permissions := iggcon.Permissions{
		Global: iggcon.GlobalPermissions{
			ManageServers: true,
			ReadServers:   true,
			ManageUsers:   true,
			ReadUsers:     true,
			ManageStreams: true,
			ReadStreams:   true,
			ManageTopics:  true,
			ReadTopics:    true,
			PollMessages:  false,
			SendMessages:  true,
		},
		Streams: map[int]*iggcon.StreamPermissions{},
	}

	tests := []testCase{
		{
			name: "user with no permissions",
			payload: func() []byte {
				buf := slices.Clone(header)
				buf = append(buf, noPermissions...)
				return buf
			}(),
			want: &iggcon.UserInfoDetails{
				UserInfo:    user,
				Permissions: nil,
			},
			wantErr: nil,
		},
		{
			name: "user with permissions",
			payload: func() []byte {
				buf := slices.Clone(header)
				buf = append(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, uint32(permissionsLength))
				buf = append(buf, withPermissions...)
				return buf
			}(),
			want: &iggcon.UserInfoDetails{
				UserInfo:    user,
				Permissions: &permissions,
			},
			wantErr: nil,
		},
		{
			name: "user with permission length field larger than payload",
			payload: func() []byte {
				buf := slices.Clone(header)
				buf = append(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, ^uint32(0))
				buf = append(buf, withPermissions...)
				return buf
			}(),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name: "user with permission payload larger than length field",
			payload: func() []byte {
				buf := slices.Clone(header)
				buf = append(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, uint32(0))
				buf = append(buf, withPermissions...)
				return buf
			}(),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name: "user with no permission with trailing bytes",
			payload: func() []byte {
				buf := slices.Clone(header)
				buf = append(buf, noPermissions...)
				buf = append(buf, []byte{0, 1}...)
				return buf
			}(),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name: "user with permissions with trailing bytes",
			payload: func() []byte {
				buf := slices.Clone(header)
				buf = append(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, uint32(permissionsLength))
				buf = append(buf, withPermissions...)
				buf = append(buf, []byte{0, 1}...)
				return buf
			}(),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
	}

	userWithPermissionsPayload := func() []byte {
		buf := slices.Clone(header)
		buf = append(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(permissionsLength))
		buf = append(buf, withPermissions...)
		return buf
	}()

	userNoPermissionsPayload := func() []byte {
		buf := slices.Clone(header)
		buf = append(buf, noPermissions...)
		return buf
	}()

	for cut := 1; cut < len(userNoPermissionsPayload); cut++ {
		tests = append(tests, testCase{
			name:    fmt.Sprintf("truncated to %d bytes", cut),
			payload: userNoPermissionsPayload[:cut:cut],
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		})
	}

	for cut := 1; cut < len(userWithPermissionsPayload); cut++ {
		tests = append(tests, testCase{
			name:    fmt.Sprintf("truncated to %d bytes", cut),
			payload: userWithPermissionsPayload[:cut:cut],
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DeserializeUser(tt.payload)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("DeserializeUser(%x) error = %v, want error %v", tt.payload, err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("DeserializeUser(%x) = %v, want %v", tt.payload, got, tt.want)
			}
		})
	}
}

func TestDeserializePermissions(t *testing.T) {
	type testCase struct {
		name    string
		payload []byte
		want    *iggcon.Permissions
		wantErr error
	}

	globalPermissions := iggcon.GlobalPermissions{
		ManageServers: true,
		ReadServers:   true,
		ManageUsers:   true,
		ReadUsers:     true,
		ManageStreams: true,
		ReadStreams:   true,
		ManageTopics:  true,
		ReadTopics:    true,
		PollMessages:  false,
		SendMessages:  true,
	}

	streamPermissions := func(topicsMap map[int]*iggcon.TopicPermissions) *iggcon.StreamPermissions {
		return &iggcon.StreamPermissions{
			ManageStream: true,
			ReadStream:   true,
			ManageTopics: true,
			PollMessages: true,
			SendMessages: false,
			ReadTopics:   true,
			Topics:       topicsMap,
		}
	}

	topicPermissions := iggcon.TopicPermissions{
		ManageTopic:  true,
		ReadTopic:    true,
		PollMessages: false,
		SendMessages: true,
	}

	globalPermissionsPayload := []byte{1, 1, 1, 1, 1, 1, 1, 1, 0, 1}
	streamPermissionsPayload := []byte{1, 1, 1, 1, 1, 0}
	topicPermissionsPayload := []byte{1, 1, 0, 1}

	stream := func(id uint32, topicIDs ...uint32) []byte {
		buf := binary.LittleEndian.AppendUint32(nil, id)
		buf = append(buf, streamPermissionsPayload...)
		if len(topicIDs) != 0 {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}
		for i, tId := range topicIDs {
			buf = binary.LittleEndian.AppendUint32(buf, tId)
			buf = append(buf, topicPermissionsPayload...)
			if i < len(topicIDs)-1 {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
		}
		return buf
	}

	tests := []testCase{
		{
			name:    "global permissions",
			payload: append(globalPermissionsPayload, 0),
			want: &iggcon.Permissions{
				Global:  globalPermissions,
				Streams: map[int]*iggcon.StreamPermissions{},
			},
			wantErr: nil,
		},
		{
			name:    "global permissions with trailing bytes",
			payload: append(globalPermissionsPayload, []byte{0, 1, 1}...),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name: "one stream",
			payload: func() []byte {
				buf := append(globalPermissionsPayload, 1)
				buf = append(buf, stream(1)...)
				buf = append(buf, 0)
				return buf
			}(),
			want: &iggcon.Permissions{
				Global: globalPermissions,
				Streams: map[int]*iggcon.StreamPermissions{
					1: streamPermissions(
						map[int]*iggcon.TopicPermissions{},
					),
				},
			},
			wantErr: nil,
		},
		{
			name: "several streams",
			payload: func() []byte {
				buf := append(globalPermissionsPayload, 1)
				buf = append(buf, stream(1)...)
				buf = append(buf, 1)
				buf = append(buf, stream(2)...)
				buf = append(buf, 1)
				buf = append(buf, stream(3)...)
				buf = append(buf, 0)
				return buf
			}(),
			want: &iggcon.Permissions{
				Global: globalPermissions,
				Streams: map[int]*iggcon.StreamPermissions{
					1: streamPermissions(
						map[int]*iggcon.TopicPermissions{},
					),
					2: streamPermissions(
						map[int]*iggcon.TopicPermissions{},
					),
					3: streamPermissions(
						map[int]*iggcon.TopicPermissions{},
					),
				},
			},
			wantErr: nil,
		},
		{
			name: "stream and one topic",
			payload: func() []byte {
				buf := append(globalPermissionsPayload, 1)
				buf = append(buf, stream(1, 1)...)
				buf = append(buf, 0)
				return buf
			}(),
			want: &iggcon.Permissions{
				Global: globalPermissions,
				Streams: map[int]*iggcon.StreamPermissions{
					1: streamPermissions(
						map[int]*iggcon.TopicPermissions{
							1: &topicPermissions,
						},
					),
				},
			},
		},
		{
			name: "stream and several topics",
			payload: func() []byte {
				buf := append(globalPermissionsPayload, 1)
				buf = append(buf, stream(1, 1, 2, 3)...)
				buf = append(buf, 0)
				return buf
			}(),
			want: &iggcon.Permissions{
				Global: globalPermissions,
				Streams: map[int]*iggcon.StreamPermissions{
					1: streamPermissions(
						map[int]*iggcon.TopicPermissions{
							1: &topicPermissions,
							2: &topicPermissions,
							3: &topicPermissions,
						},
					),
				},
			},
			wantErr: nil,
		},
		{
			name: "streams with and without topics",
			payload: func() []byte {
				buf := append(globalPermissionsPayload, 1)
				buf = append(buf, stream(1, 1, 2, 3)...)
				buf = append(buf, 1)
				buf = append(buf, stream(2)...)
				buf = append(buf, 0)
				return buf
			}(),
			want: &iggcon.Permissions{
				Global: globalPermissions,
				Streams: map[int]*iggcon.StreamPermissions{
					1: streamPermissions(
						map[int]*iggcon.TopicPermissions{
							1: &topicPermissions,
							2: &topicPermissions,
							3: &topicPermissions,
						},
					),
					2: streamPermissions(
						map[int]*iggcon.TopicPermissions{},
					),
				},
			},
			wantErr: nil,
		},
		{
			name: "streams and topic with trailing bytes",
			payload: func() []byte {
				buf := append(globalPermissionsPayload, 1)
				buf = append(buf, stream(1, 1, 2, 3)...)
				buf = append(buf, 1)
				buf = append(buf, stream(2)...)
				buf = append(buf, 0)
				// trailing
				buf = append(buf, []byte{0, 1}...)
				return buf
			}(),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
	}

	valid := func() []byte {
		buf := append(globalPermissionsPayload, 1)
		buf = append(buf, stream(1, 1, 2, 3)...)
		buf = append(buf, 1)
		buf = append(buf, stream(2)...)
		buf = append(buf, 0)
		return buf
	}()

	for cut := 1; cut < len(valid); cut++ {
		tests = append(tests, testCase{
			name:    fmt.Sprintf("truncated to %d bytes", cut),
			payload: valid[:cut:cut],
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := deserializePermissions(tt.payload)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("deserializePermissions(%x) error = %v, want error %v", tt.payload, err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("deserializePermissions(%x) = %v, want %v", tt.payload, got, tt.want)
			}
		})
	}
}

func TestDeserializeConsumerGroup_Deserialization(t *testing.T) {
	type testCase struct {
		name    string
		payload []byte
		want    *iggcon.ConsumerGroupDetails
		wantErr error
	}

	appendName := func(buf []byte, name string) []byte {
		buf = append(buf, byte(len(name)))
		buf = append(buf, name...)
		return buf
	}

	valid := func() []byte {
		// consumer group
		buf := binary.LittleEndian.AppendUint32(nil, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 3)
		buf = binary.LittleEndian.AppendUint32(buf, 2)
		buf = appendName(buf, "ValidGroup")

		// members
		buf = binary.LittleEndian.AppendUint32(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 2)
		buf = binary.LittleEndian.AppendUint32(buf, 101)
		buf = binary.LittleEndian.AppendUint32(buf, 102)

		buf = binary.LittleEndian.AppendUint32(buf, 2)
		buf = binary.LittleEndian.AppendUint32(buf, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 201)

		return buf
	}()

	tests := []testCase{
		{
			name: "valid group, members in order",
			payload: func() []byte {
				// consumer group
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 3)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = appendName(buf, "ValidGroup")

				// members
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 101)
				buf = binary.LittleEndian.AppendUint32(buf, 102)

				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 201)

				return buf
			}(),
			want: &iggcon.ConsumerGroupDetails{
				ConsumerGroup: iggcon.ConsumerGroup{
					Id:              1,
					PartitionsCount: 3,
					MembersCount:    2,
					Name:            "ValidGroup",
				},
				Members: []iggcon.ConsumerGroupMember{
					{
						ID:              1,
						PartitionsCount: 2,
						Partitions:      []uint32{101, 102},
					},
					{
						ID:              2,
						PartitionsCount: 1,
						Partitions:      []uint32{201},
					},
				},
			},
			wantErr: nil,
		},
		{
			name: "valid group, members out of order",
			payload: func() []byte {
				// consumer group
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 6)
				buf = binary.LittleEndian.AppendUint32(buf, 3)
				buf = appendName(buf, "ValidGroup")
				// members
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 201)

				buf = binary.LittleEndian.AppendUint32(buf, 3)
				buf = binary.LittleEndian.AppendUint32(buf, 3)
				buf = binary.LittleEndian.AppendUint32(buf, 301)
				buf = binary.LittleEndian.AppendUint32(buf, 302)
				buf = binary.LittleEndian.AppendUint32(buf, 303)

				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 101)
				buf = binary.LittleEndian.AppendUint32(buf, 102)

				return buf
			}(),
			want: &iggcon.ConsumerGroupDetails{
				ConsumerGroup: iggcon.ConsumerGroup{
					Id:              1,
					PartitionsCount: 6,
					MembersCount:    3,
					Name:            "ValidGroup",
				},
				Members: []iggcon.ConsumerGroupMember{
					{
						ID:              1,
						PartitionsCount: 2,
						Partitions:      []uint32{101, 102},
					},
					{
						ID:              2,
						PartitionsCount: 1,
						Partitions:      []uint32{201},
					},
					{
						ID:              3,
						PartitionsCount: 3,
						Partitions:      []uint32{301, 302, 303},
					},
				},
			},
			wantErr: nil,
		},
		{
			name: "string length byte points past payload",
			payload: func() []byte {
				// consumer group
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = append(buf, ^uint8(0))
				buf = append(buf, "ValidGroup"...)
				// members
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 101)
				buf = binary.LittleEndian.AppendUint32(buf, 102)

				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 201)

				return buf
			}(),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name: "group with empty members",
			payload: func() []byte {
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 0)
				buf = appendName(buf, "EmptyMembers")

				return buf
			}(),
			want: &iggcon.ConsumerGroupDetails{
				ConsumerGroup: iggcon.ConsumerGroup{
					Id:              1,
					PartitionsCount: 1,
					MembersCount:    0,
					Name:            "EmptyMembers",
				},
				Members: []iggcon.ConsumerGroupMember{},
			},
			wantErr: nil,
		},
		{
			name: "fewer members than declared",
			payload: func() []byte {
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = appendName(buf, "ValidGroup")
				// members
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 101)
				buf = binary.LittleEndian.AppendUint32(buf, 102)

				return buf
			}(),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
		{
			name: "trailing bytes",
			payload: func() []byte {
				// consumer group
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = appendName(buf, "TrailingGroup")

				// members
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 101)
				buf = binary.LittleEndian.AppendUint32(buf, 102)

				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 201)

				buf = binary.LittleEndian.AppendUint16(buf, 123)

				return buf
			}(),
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		},
	}

	for cut := 1; cut < len(valid); cut++ {
		tests = append(tests, testCase{
			name:    fmt.Sprintf("truncated to %d bytes", cut),
			payload: valid[:cut:cut],
			want:    nil,
			wantErr: ierror.ErrInvalidFormat,
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DeserializeConsumerGroup(tt.payload)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("DeserializeConsumerGroup(%x) error = %v, want error %v", tt.payload, err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("DeserializeConsumerGroup(%x) = %v, want %v", tt.payload, got, tt.want)
			}
		})
	}
}

func TestDeserializeToConsumerGroupMember_Deserialization(t *testing.T) {
	type testCase struct {
		name      string
		payload   []byte
		pos       int
		readBytes int
		want      iggcon.ConsumerGroupMember
		wantErr   error
	}

	tests := []testCase{
		{
			name: "valid consumer group member",
			payload: func() []byte {
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 101)
				buf = binary.LittleEndian.AppendUint32(buf, 102)
				return buf
			}(),
			pos:       0,
			readBytes: 16,
			want:      iggcon.ConsumerGroupMember{ID: 1, PartitionsCount: 2, Partitions: []uint32{101, 102}},
			wantErr:   nil,
		},
		{
			name: "partition count exceeds remaining bytes",
			payload: func() []byte {
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, ^uint32(0))
				buf = binary.LittleEndian.AppendUint32(buf, 101)
				buf = binary.LittleEndian.AppendUint32(buf, 102)
				return buf
			}(),
			pos:       0,
			readBytes: 0,
			wantErr:   ierror.ErrInvalidFormat,
		},
		{
			name: "partitions is nil when empty",
			payload: func() []byte {
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 0)
				return buf
			}(),
			pos:       0,
			readBytes: 8,
			want:      iggcon.ConsumerGroupMember{ID: 1, PartitionsCount: 0, Partitions: nil},
			wantErr:   nil,
		},
		{
			name: "member at position > 0",
			payload: func() []byte {
				// first consumer
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 101)
				buf = binary.LittleEndian.AppendUint32(buf, 102)
				// second consumer
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 3)
				buf = binary.LittleEndian.AppendUint32(buf, 201)
				buf = binary.LittleEndian.AppendUint32(buf, 202)
				buf = binary.LittleEndian.AppendUint32(buf, 203)
				return buf
			}(),
			pos:       16,
			readBytes: 20,
			want:      iggcon.ConsumerGroupMember{ID: 2, PartitionsCount: 3, Partitions: []uint32{201, 202, 203}},
			wantErr:   nil,
		},
		{
			name: "trailing bytes after member",
			payload: func() []byte {
				// first consumer
				buf := binary.LittleEndian.AppendUint32(nil, 1)
				buf = binary.LittleEndian.AppendUint32(buf, 2)
				buf = binary.LittleEndian.AppendUint32(buf, 101)
				buf = binary.LittleEndian.AppendUint32(buf, 102)
				// trailing
				buf = binary.LittleEndian.AppendUint16(buf, 123)
				return buf
			}(),
			pos:       0,
			readBytes: 16,
			want:      iggcon.ConsumerGroupMember{ID: 1, PartitionsCount: 2, Partitions: []uint32{101, 102}},
			wantErr:   nil,
		},
	}

	valid := func() []byte {
		buf := binary.LittleEndian.AppendUint32(nil, 1)
		buf = binary.LittleEndian.AppendUint32(buf, 2)
		buf = binary.LittleEndian.AppendUint32(buf, 101)
		buf = binary.LittleEndian.AppendUint32(buf, 102)
		return buf
	}()

	for cut := 1; cut < len(valid); cut++ {
		tests = append(tests, testCase{
			name:      fmt.Sprintf("truncated to %d bytes", cut),
			payload:   valid[:cut:cut],
			pos:       0,
			readBytes: 0,
			want:      iggcon.ConsumerGroupMember{},
			wantErr:   ierror.ErrInvalidFormat,
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, read, err := DeserializeToConsumerGroupMember(tt.payload, tt.pos)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("DeserializeToConsumerGroupMember(%x) error = %v, want error %v", tt.payload, err, tt.wantErr)
			}
			if read != tt.readBytes {
				t.Errorf("DeserializeToConsumerGroupMember(%x) read = %v, expected %v", tt.payload, read, tt.readBytes)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("DeserializeToConsumerGroupMember(%x) = %v, want %v", tt.payload, got, tt.want)
			}
		})
	}
}
