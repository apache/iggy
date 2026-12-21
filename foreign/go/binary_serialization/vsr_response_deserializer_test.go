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
	"encoding/hex"
	"math"
	"testing"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/batch"
	"github.com/klauspost/compress/s2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// confirmationPayload builds [count u32] followed by one entry per argument.
func confirmationPayload(entries ...iggcon.SendMessagesConfirmation) []byte {
	payload := binary.LittleEndian.AppendUint32(nil, uint32(len(entries)))
	for _, entry := range entries {
		payload = binary.LittleEndian.AppendUint32(payload, entry.StreamId)
		payload = binary.LittleEndian.AppendUint32(payload, entry.TopicId)
		payload = binary.LittleEndian.AppendUint32(payload, entry.PartitionId)
		payload = binary.LittleEndian.AppendUint64(payload, entry.BaseOffset)
	}
	return payload
}

func TestDeserializeSendMessagesConfirmations_DecodesTheGoldenVector(t *testing.T) {
	// From core/binary_protocol/src/responses/messages/send_messages.rs.
	golden := []byte{
		0x01, 0x00, 0x00, 0x00,
		0x01, 0x00, 0x00, 0x00,
		0x02, 0x00, 0x00, 0x00,
		0x03, 0x00, 0x00, 0x00,
		0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	}
	require.Len(t, golden, 24)

	response, err := DeserializeSendMessagesConfirmations(golden)
	require.NoError(t, err)
	assert.Equal(t, []iggcon.SendMessagesConfirmation{
		{StreamId: 1, TopicId: 2, PartitionId: 3, BaseOffset: 4},
	}, response.Confirmations)
}

func TestDeserializeSendMessagesConfirmations_DecodesMultipleEntries(t *testing.T) {
	entries := []iggcon.SendMessagesConfirmation{
		{StreamId: 1, TopicId: 2, PartitionId: 0, BaseOffset: 0},
		{StreamId: 1, TopicId: 2, PartitionId: 1, BaseOffset: 1 << 40},
		{StreamId: 9, TopicId: 8, PartitionId: 7, BaseOffset: 0xFFFFFFFFFFFFFFFF},
	}

	response, err := DeserializeSendMessagesConfirmations(confirmationPayload(entries...))
	require.NoError(t, err)
	assert.Equal(t, entries, response.Confirmations)
}

func TestDeserializeSendMessagesConfirmations_TreatsAnEmptyPayloadAsSuccess(t *testing.T) {
	response, err := DeserializeSendMessagesConfirmations(nil)
	require.NoError(t, err)
	assert.Empty(t, response.Confirmations)
}

func TestDeserializeSendMessagesConfirmations_AcceptsAZeroCount(t *testing.T) {
	response, err := DeserializeSendMessagesConfirmations(confirmationPayload())
	require.NoError(t, err)
	assert.Empty(t, response.Confirmations)
}

func TestDeserializeSendMessagesConfirmations_RejectsEveryTruncation(t *testing.T) {
	payload := confirmationPayload(
		iggcon.SendMessagesConfirmation{StreamId: 1, TopicId: 2, PartitionId: 3, BaseOffset: 4})

	for length := 1; length < len(payload); length++ {
		_, err := DeserializeSendMessagesConfirmations(payload[:length])
		assert.Error(t, err, "truncated to %d bytes", length)
	}
}

func TestDeserializeSendMessagesConfirmations_RejectsTrailingBytes(t *testing.T) {
	payload := append(confirmationPayload(
		iggcon.SendMessagesConfirmation{StreamId: 1}), 0x00)

	_, err := DeserializeSendMessagesConfirmations(payload)
	assert.Error(t, err)
}

func TestDeserializeSendMessagesConfirmations_RejectsAShortCountWord(t *testing.T) {
	_, err := DeserializeSendMessagesConfirmations([]byte{0, 0, 0, 0, 0})
	assert.Error(t, err)
}

func TestDeserializeSendMessagesConfirmations_DoesNotAllocateOnABogusCount(t *testing.T) {
	payload := binary.LittleEndian.AppendUint32(nil, 0xFFFFFFFF)

	_, err := DeserializeSendMessagesConfirmations(payload)
	assert.Error(t, err)
}

// assignmentPayload builds [generation u64][count u32][partition u32 x n].
func assignmentPayload(generation uint64, partitions ...uint32) []byte {
	payload := binary.LittleEndian.AppendUint64(nil, generation)
	payload = binary.LittleEndian.AppendUint32(payload, uint32(len(partitions)))
	for _, partition := range partitions {
		payload = binary.LittleEndian.AppendUint32(payload, partition)
	}
	return payload
}

func TestDeserializeConsumerGroupAssignment_DecodesTheGolden(t *testing.T) {
	assignment, err := DeserializeConsumerGroupAssignment(assignmentPayload(7, 0, 2, 4))
	require.NoError(t, err)
	require.NotNil(t, assignment)
	assert.Equal(t, uint64(7), assignment.Generation)
	assert.Equal(t, []uint32{0, 2, 4}, assignment.Partitions)
}

func TestDeserializeConsumerGroupAssignment_ReportsANonMemberAsATypedError(t *testing.T) {
	assignment, err := DeserializeConsumerGroupAssignment(nil)
	assert.ErrorIs(t, err, ierror.ErrConsumerGroupMemberNotFound)
	assert.Nil(t, assignment)
}

func TestDeserializeConsumerGroupAssignment_AcceptsAnEmptyAssignment(t *testing.T) {
	assignment, err := DeserializeConsumerGroupAssignment(assignmentPayload(3))
	require.NoError(t, err)
	require.NotNil(t, assignment)
	assert.Equal(t, uint64(3), assignment.Generation)
	assert.Empty(t, assignment.Partitions)
}

func TestDeserializeConsumerGroupAssignment_RejectsEveryTruncation(t *testing.T) {
	payload := assignmentPayload(7, 0, 2)

	for length := 1; length < len(payload); length++ {
		_, err := DeserializeConsumerGroupAssignment(payload[:length])
		assert.Error(t, err, "truncated to %d bytes", length)
	}
}

func TestDeserializeConsumerGroupAssignment_RejectsTrailingBytes(t *testing.T) {
	payload := append(assignmentPayload(7, 0), 0x00)

	_, err := DeserializeConsumerGroupAssignment(payload)
	assert.Error(t, err)
}

func TestDeserializeConsumerGroupAssignment_DoesNotAllocateOnABogusCount(t *testing.T) {
	payload := binary.LittleEndian.AppendUint64(nil, 1)
	payload = binary.LittleEndian.AppendUint32(payload, 0xFFFFFFFF)

	_, err := DeserializeConsumerGroupAssignment(payload)
	assert.Error(t, err)
}

// batchFrame is one message frame of a fabricated batch record. Frame
// checksums stay zero: a poll decode passes them through unverified.
type batchFrame struct {
	offsetDelta    uint32
	timestampDelta uint32
	payload        []byte
	userHeaders    []byte
}

// appendBatchRecord appends one batch record carrying the given frames.
func appendBatchRecord(body []byte, baseOffset, baseTimestamp, originTimestamp uint64, frames ...batchFrame) []byte {
	recordStart := len(body)
	body = append(body, make([]byte, batch.HeaderSize)...)
	for _, frame := range frames {
		frameStart := len(body)
		body = append(body, make([]byte, batch.MessageHeaderSize)...)
		binary.LittleEndian.PutUint32(body[frameStart+24:], frame.offsetDelta)
		binary.LittleEndian.PutUint32(body[frameStart+28:], frame.timestampDelta)
		binary.LittleEndian.PutUint32(body[frameStart+32:], uint32(len(frame.userHeaders)))
		binary.LittleEndian.PutUint32(body[frameStart+36:], uint32(len(frame.payload)))
		body = append(body, frame.payload...)
		body = append(body, frame.userHeaders...)
	}
	header := batch.Header{
		BaseOffset:      baseOffset,
		BaseTimestamp:   baseTimestamp,
		OriginTimestamp: originTimestamp,
		BatchLength:     uint64(len(body) - recordStart),
		MessageCount:    uint32(len(frames)),
	}
	header.EncodeInto(body[recordStart:])
	return body
}

// pollPayload builds a poll reply body carrying the given messages in one
// batch record.
func pollPayload(t *testing.T, partitionId uint32, payloads ...[]byte) []byte {
	t.Helper()

	frames := make([]batchFrame, 0, len(payloads))
	for index, payload := range payloads {
		frames = append(frames, batchFrame{offsetDelta: uint32(index), payload: payload})
	}
	return pollReply(partitionId, frames...)
}

// pollReply builds a poll reply body carrying the given frames in one batch
// record.
func pollReply(partitionId uint32, frames ...batchFrame) []byte {
	body := binary.LittleEndian.AppendUint32(nil, partitionId)
	body = binary.LittleEndian.AppendUint64(body, 42)
	body = binary.LittleEndian.AppendUint32(body, uint32(len(frames)))
	body = append(body, make([]byte, iggcon.PartitionContextSize)...)
	return appendBatchRecord(body, 0, 0, 0, frames...)
}

func TestDeserializeFetchMessagesResponse_DecodesABatch(t *testing.T) {
	payload := pollPayload(t, 3, []byte("first"), []byte("second"))

	polled, err := DeserializeFetchMessagesResponse(payload, iggcon.MESSAGE_COMPRESSION_NONE)
	require.NoError(t, err)
	assert.Equal(t, uint32(3), polled.PartitionId)
	assert.Equal(t, uint64(42), polled.CurrentOffset)
	require.Len(t, polled.Messages, 2)
	assert.Equal(t, []byte("first"), polled.Messages[0].Payload)
	assert.Equal(t, []byte("second"), polled.Messages[1].Payload)
}

func TestDeserializeFetchMessagesResponse_TreatsAnEmptyPayloadAsAnEmptyBatch(t *testing.T) {
	polled, err := DeserializeFetchMessagesResponse(nil, iggcon.MESSAGE_COMPRESSION_NONE)
	require.NoError(t, err)
	assert.Empty(t, polled.Messages)
}

func TestDeserializeFetchMessagesResponse_ReturnsAnEmptyMessagePayloadAsItIs(t *testing.T) {
	tests := []struct {
		compression iggcon.IggyMessageCompression
		encode      func(dst, src []byte) []byte
	}{
		{iggcon.MESSAGE_COMPRESSION_NONE, func(_, src []byte) []byte { return src }},
		{iggcon.MESSAGE_COMPRESSION_S2, s2.Encode},
		{iggcon.MESSAGE_COMPRESSION_S2_BETTER, s2.EncodeBetter},
		{iggcon.MESSAGE_COMPRESSION_S2_BEST, s2.EncodeBest},
	}
	following := []byte("payload after the empty one")
	for _, tt := range tests {
		t.Run(string(tt.compression), func(t *testing.T) {
			payload := pollPayload(t, 1, []byte{}, tt.encode(nil, following))

			polled, err := DeserializeFetchMessagesResponse(payload, tt.compression)

			require.NoError(t, err)
			require.Len(t, polled.Messages, 2)
			assert.Empty(t, polled.Messages[0].Payload)
			assert.Equal(t, uint32(0), polled.Messages[0].Header.PayloadLength)
			assert.Equal(t, following, polled.Messages[1].Payload)
			assert.Equal(t, uint32(len(following)), polled.Messages[1].Header.PayloadLength)
		})
	}
}

func TestDeserializeFetchMessagesResponse_KeepsAnEmptyS2PayloadApartFromTheReply(t *testing.T) {
	userHeaders := []byte{1, 2, 3, 4}
	payload := pollReply(1, batchFrame{payload: []byte{}, userHeaders: userHeaders})

	polled, err := DeserializeFetchMessagesResponse(payload, iggcon.MESSAGE_COMPRESSION_S2)

	require.NoError(t, err)
	require.Len(t, polled.Messages, 1)
	message := polled.Messages[0]
	_ = append(message.Payload, 0xFF)
	assert.Equal(t, userHeaders, message.UserHeaders)
}

func TestDeserializeFetchMessagesResponse_RejectsEveryTruncation(t *testing.T) {
	payload := pollPayload(t, 1, []byte("first"), []byte("second"))

	for length := 1; length < len(payload); length++ {
		_, err := DeserializeFetchMessagesResponse(
			payload[:length], iggcon.MESSAGE_COMPRESSION_NONE)
		assert.Error(t, err,
			"a reply truncated to %d bytes must not decode as a shorter batch", length)
	}
}

func TestDeserializeFetchMessagesResponse_RejectsACountAboveTheDecodedMessages(t *testing.T) {
	payload := pollPayload(t, 1, []byte("only"))
	binary.LittleEndian.PutUint32(payload[12:16], 5)

	_, err := DeserializeFetchMessagesResponse(payload, iggcon.MESSAGE_COMPRESSION_NONE)
	assert.Error(t, err,
		"a declared count the body does not satisfy must surface, not silently shrink")
}

func TestDeserializeFetchMessagesResponse_RejectsOverrunningUserHeaders(t *testing.T) {
	body := pollPayload(t, 1, []byte("payload"))
	// Claim 64 user-header bytes the batch record does not carry.
	binary.LittleEndian.PutUint32(body[pollPrefixLength+batch.HeaderSize+32:], 64)

	_, err := DeserializeFetchMessagesResponse(body, iggcon.MESSAGE_COMPRESSION_NONE)
	assert.Error(t, err, "user headers past the batch record must not panic or pass")
}

func TestDeserializeFetchMessagesResponse_RejectsNonzeroReservedFrameBytes(t *testing.T) {
	body := pollPayload(t, 1, []byte("payload"))
	body[pollPrefixLength+batch.HeaderSize+40] = 1

	_, err := DeserializeFetchMessagesResponse(body, iggcon.MESSAGE_COMPRESSION_NONE)
	assert.Error(t, err, "a frame with nonzero reserved bytes must not decode")
}

func TestDeserializeFetchMessagesResponse_ResolvesASlicedRecordsLeadingDelta(t *testing.T) {
	// A server-sliced record keeps the stored base offset; the first frame's
	// delta positions it inside the original batch.
	body := binary.LittleEndian.AppendUint32(nil, 1)
	body = binary.LittleEndian.AppendUint64(body, 53)
	body = binary.LittleEndian.AppendUint32(body, 1)
	body = append(body, make([]byte, iggcon.PartitionContextSize)...)
	body = appendBatchRecord(body, 50, 9000, 0,
		batchFrame{offsetDelta: 3, payload: []byte("tail")})

	polled, err := DeserializeFetchMessagesResponse(body, iggcon.MESSAGE_COMPRESSION_NONE)
	require.NoError(t, err)
	require.Len(t, polled.Messages, 1)
	assert.Equal(t, uint64(53), polled.Messages[0].Header.Offset)
	assert.Equal(t, uint64(9000), polled.Messages[0].Header.Timestamp)
}

// goldenPollBody is a poll reply generated by the Rust encoder: partition 3,
// current offset 101, and one batch record stamped with base offset 100 and
// base timestamp 5000 carrying two messages.
const goldenPollBody = "03000000650000000000000002000000110000000000000009000000000000003400000000000000030000000000000064000000000000008813000000000000e8030000000000008c01000000000000c96826b38a8feed202000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000bfd2b9205a759675070000000000000000000000000000000000000000000000000000000d000000000000000000000066697273742d7061796c6f6164d66b7e1c758eb7c0080000000000000000000000000000000100000032000000110000000e00000000000000000000007365636f6e642d7061796c6f6164757365722d6865616465722d6279746573"

func TestDeserializeFetchMessagesResponse_DecodesTheGoldenVector(t *testing.T) {
	body, err := hex.DecodeString(goldenPollBody)
	require.NoError(t, err)

	polled, err := DeserializeFetchMessagesResponse(body, iggcon.MESSAGE_COMPRESSION_NONE)
	require.NoError(t, err)

	assert.Equal(t, uint32(3), polled.PartitionId)
	assert.Equal(t, uint64(101), polled.CurrentOffset)
	assert.Equal(t, uint32(2), polled.MessageCount)
	assert.Equal(t, iggcon.PartitionContext{Incarnation: 17, OwnerGeneration: 9, MetadataOp: 52}, polled.Context)
	require.Len(t, polled.Messages, 2)

	first := polled.Messages[0]
	assert.Equal(t, iggcon.MessageID{7}, first.Header.Id)
	assert.Equal(t, uint64(100), first.Header.Offset)
	assert.Equal(t, uint64(5000), first.Header.Timestamp)
	assert.Equal(t, uint64(1000), first.Header.OriginTimestamp)
	assert.Equal(t, uint64(0x7596755a20b9d2bf), first.Header.Checksum)
	assert.Equal(t, []byte("first-payload"), first.Payload)
	assert.Empty(t, first.UserHeaders)

	second := polled.Messages[1]
	assert.Equal(t, iggcon.MessageID{8}, second.Header.Id)
	assert.Equal(t, uint64(101), second.Header.Offset)
	assert.Equal(t, uint64(5000), second.Header.Timestamp)
	assert.Equal(t, uint64(1050), second.Header.OriginTimestamp)
	assert.Equal(t, uint64(0xc0b78e751c7e6bd6), second.Header.Checksum)
	assert.Equal(t, []byte("second-payload"), second.Payload)
	assert.Equal(t, []byte("user-header-bytes"), second.UserHeaders)
}

// goldenFetchReply is a fetch reply generated by the Rust encoder. Partition
// 1 is served: current offset 41, context (3, 9, 12), next offset 42 and one
// batch record that carries the message "hello" at offset 41, with id 1,
// base timestamp 1700000000000100 and origin timestamp 1700000000000000.
// Partition 2 is refused with NotPrimary.
const goldenFetchReply = "020000000100000000000000290000000000000001000000030000000000000009000000000000000c000000000000002a000000000000003501000002000000590000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000100000000000000290000000000000064401e18240a060000401e18240a06003501000000000000bd2d787d3cdb745c010000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000008e5ca59edbbdbfb90100000000000000000000000000000000000000000000000000000005000000000000000000000068656c6c6f"

func TestDeserializeFetchSections_DecodesTheGoldenVector(t *testing.T) {
	body, err := hex.DecodeString(goldenFetchReply)
	require.NoError(t, err)

	sections, err := DeserializeFetchSections(body, iggcon.MESSAGE_COMPRESSION_NONE)
	require.NoError(t, err)

	require.Len(t, sections, 2)
	served, refused := sections[0], sections[1]
	assert.Equal(t, uint32(1), served.PartitionId)
	require.NoError(t, served.Err)
	assert.Equal(t, uint64(41), served.CurrentOffset)
	assert.Equal(t, uint32(1), served.MessageCount)
	assert.Equal(t, iggcon.PartitionContext{Incarnation: 3, OwnerGeneration: 9, MetadataOp: 12}, served.Context)
	assert.Equal(t, uint64(42), served.NextOffset)
	assert.Len(t, served.Records, 309)
	assert.Equal(t, uint32(2), refused.PartitionId)
	require.ErrorIs(t, refused.Err, ierror.ErrNotPrimary)
	assert.Empty(t, refused.Records)

	polled, err := DeserializeSectionMessages(served)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), polled.PartitionId)
	assert.Equal(t, uint64(41), polled.CurrentOffset)
	assert.Equal(t, served.Context, polled.Context)
	require.Len(t, polled.Messages, 1)
	message := polled.Messages[0]
	assert.Equal(t, uint64(41), message.Header.Offset)
	assert.Equal(t, iggcon.MessageID{1}, message.Header.Id)
	assert.Equal(t, uint64(1700000000000100), message.Header.Timestamp)
	assert.Equal(t, uint64(1700000000000000), message.Header.OriginTimestamp)
	assert.Equal(t, []byte("hello"), message.Payload)

	_, err = DeserializeSectionMessages(refused)
	require.ErrorIs(t, err, ierror.ErrNotPrimary, "a refused section decodes to its refusal")
}

// fetchSectionHeader is a section header of a fetch reply for partition with
// status and records_len, and every other field zero.
func fetchSectionHeader(partition, status, recordsLength uint32) []byte {
	header := make([]byte, fetchSectionHeaderSize)
	binary.LittleEndian.PutUint32(header, partition)
	binary.LittleEndian.PutUint32(header[sectionStatusAt:], status)
	binary.LittleEndian.PutUint32(header[sectionRecordsLengthAt:], recordsLength)
	return header
}

// fetchReply is a fetch reply with the section headers and records.
func fetchReply(headers [][]byte, records []byte) []byte {
	reply := binary.LittleEndian.AppendUint32(nil, uint32(len(headers)))
	for _, header := range headers {
		reply = append(reply, header...)
	}
	return append(reply, records...)
}

func TestDeserializeFetchSections_AnEmptyTableHasNoSections(t *testing.T) {
	sections, err := DeserializeFetchSections(fetchReply(nil, nil), iggcon.MESSAGE_COMPRESSION_NONE)

	require.NoError(t, err)
	assert.Empty(t, sections)
}

func TestDeserializeFetchSections_RejectsATableThatDisagreesWithItsBody(t *testing.T) {
	served := fetchSectionHeader(1, 0, 4)
	tooMany := binary.LittleEndian.AppendUint32(nil, iggcon.MaxPartitionsPerRequest+1)
	tooMany = append(tooMany, make([]byte, (iggcon.MaxPartitionsPerRequest+1)*fetchSectionHeaderSize)...)
	for _, tc := range []struct {
		name  string
		reply []byte
	}{
		{"a body short of the section count", []byte{1, 0, 0}},
		{"a table that does not fit the body", fetchReply([][]byte{served}, nil)[:fetchSectionsCountSize+fetchSectionHeaderSize-1]},
		{"more sections than one fetch has targets", tooMany},
		{"a refused section with records", fetchReply([][]byte{fetchSectionHeader(1, uint32(ierror.NotPrimaryCode), 4)}, make([]byte, 4))},
		{"records that run past the body", fetchReply([][]byte{served}, make([]byte, 3))},
		{"bytes after the last section", fetchReply([][]byte{served}, make([]byte, 5))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := DeserializeFetchSections(tc.reply, iggcon.MESSAGE_COMPRESSION_NONE)

			require.Error(t, err)
		})
	}
}

func TestDeserializeFetchSections_SplitsTheRecordsInTableOrder(t *testing.T) {
	reply := fetchReply(
		[][]byte{fetchSectionHeader(4, 0, 2), fetchSectionHeader(7, uint32(ierror.HistoryUnavailableCode), 0), fetchSectionHeader(9, 0, 3)},
		[]byte{1, 2, 3, 4, 5})

	sections, err := DeserializeFetchSections(reply, iggcon.MESSAGE_COMPRESSION_NONE)

	require.NoError(t, err)
	require.Len(t, sections, 3)
	assert.Equal(t, []byte{1, 2}, sections[0].Records)
	require.ErrorIs(t, sections[1].Err, ierror.ErrHistoryUnavailable)
	assert.Empty(t, sections[1].Records)
	assert.Equal(t, []byte{3, 4, 5}, sections[2].Records)
}

func TestDeserializeSectionMessages_UndoesTheCompressionOfTheFetch(t *testing.T) {
	payload := []byte("compressed-payload")
	records := appendBatchRecord(nil, 7, 0, 0, batchFrame{payload: s2.Encode(nil, payload)})
	header := fetchSectionHeader(1, 0, uint32(len(records)))
	binary.LittleEndian.PutUint32(header[sectionMessageCountAt:], 1)
	sections, err := DeserializeFetchSections(fetchReply([][]byte{header}, records), iggcon.MESSAGE_COMPRESSION_S2)
	require.NoError(t, err)
	require.Len(t, sections, 1)

	polled, err := DeserializeSectionMessages(sections[0])

	require.NoError(t, err)
	require.Len(t, polled.Messages, 1)
	assert.Equal(t, uint64(7), polled.Messages[0].Header.Offset)
	assert.Equal(t, payload, polled.Messages[0].Payload)
}

func TestDeserializeToTopic_PinsTheFieldOrderOfTheWireLayout(t *testing.T) {
	const nameLenOffset = 32
	name := "orders"

	expiryValue := binary.LittleEndian.AppendUint64(nil, 60_000_000)
	explicitOptions := iggcon.GetHeadersBytes([]iggcon.HeaderEntry{
		{
			Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte("compression_algorithm")},
			Value: iggcon.HeaderValue{Kind: iggcon.String, Value: []byte("gzip")},
		},
		{
			Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte("message_expiry")},
			Value: iggcon.HeaderValue{Kind: iggcon.Uint64, Value: expiryValue},
		},
	})
	sizeValue := binary.LittleEndian.AppendUint64(nil, 1<<30)
	derivedOptions := iggcon.GetHeadersBytes([]iggcon.HeaderEntry{{
		Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte("max_topic_size")},
		Value: iggcon.HeaderValue{Kind: iggcon.Uint64, Value: sizeValue},
	}})

	payload := make([]byte, nameLenOffset+1+len(name))
	binary.LittleEndian.PutUint32(payload[0:4], 11)
	binary.LittleEndian.PutUint64(payload[4:12], 1700000000)
	binary.LittleEndian.PutUint32(payload[12:16], 3)
	binary.LittleEndian.PutUint64(payload[16:24], 4096)
	binary.LittleEndian.PutUint64(payload[24:32], 12)
	payload[nameLenOffset] = byte(len(name))
	copy(payload[nameLenOffset+1:], name)
	payload = binary.LittleEndian.AppendUint32(payload, uint32(len(explicitOptions)))
	payload = append(payload, explicitOptions...)
	payload = binary.LittleEndian.AppendUint32(payload, uint32(len(derivedOptions)))
	payload = append(payload, derivedOptions...)

	topic, readBytes, err := DeserializeToTopic(payload, 0)
	require.NoError(t, err)

	assert.Equal(t, uint32(11), topic.Id)
	assert.Equal(t, uint64(1700000000), topic.CreatedAt)
	assert.Equal(t, uint32(3), topic.PartitionsCount)
	assert.Equal(t, uint64(4096), topic.Size, "size is the u64 at +16")
	assert.Equal(t, uint64(12), topic.MessagesCount, "messages count is the u64 at +24")
	assert.Equal(t, name, topic.Name)
	assert.Equal(t, iggcon.Duration(60_000_000), topic.MessageExpiry,
		"message expiry is read from the explicit block")
	assert.Equal(t, uint8(iggcon.CompressionAlgorithmGzip), topic.CompressionAlgorithm)
	assert.Equal(t, uint64(1<<30), topic.MaxTopicSize, "the size cap is read from the derived block")
	assert.Equal(t, map[string]iggcon.HeaderValue{
		"compression_algorithm": {Kind: iggcon.String, Value: []byte("gzip")},
		"message_expiry":        {Kind: iggcon.Uint64, Value: expiryValue},
	}, topic.Options)
	assert.Equal(t, map[string]iggcon.HeaderValue{
		"max_topic_size": {Kind: iggcon.Uint64, Value: sizeValue},
	}, topic.DerivedOptions)
	assert.Equal(t, len(payload), readBytes)
}

func TestDeserializeToTopic_ResolvesMissingSettingsToTheCatalogDefaults(t *testing.T) {
	const nameLenOffset = 32
	payload := make([]byte, nameLenOffset+2)
	payload[nameLenOffset] = 1
	payload[nameLenOffset+1] = 't'
	payload = binary.LittleEndian.AppendUint32(payload, 0)
	payload = binary.LittleEndian.AppendUint32(payload, 0)

	topic, _, err := DeserializeToTopic(payload, 0)
	require.NoError(t, err)
	assert.Equal(t, iggcon.IggyExpiryNeverExpire, topic.MessageExpiry)
	assert.Equal(t, uint64(math.MaxUint64), topic.MaxTopicSize)
	assert.Equal(t, iggcon.IggyExpiryNeverExpire, topic.SegmentMaxAge)
	assert.False(t, topic.TieredStorage)
	assert.Equal(t, iggcon.Duration(86_400_000_000), topic.LocalRetentionAge)
	assert.Equal(t, uint64(math.MaxUint64), topic.LocalRetentionSize)
	assert.Equal(t, uint8(iggcon.CompressionAlgorithmNone), topic.CompressionAlgorithm)
	assert.Equal(t, iggcon.TopicTypeNormal, topic.TopicType)
	assert.Nil(t, topic.GeoMode)
	assert.Nil(t, topic.FreshUploadInterval)
	assert.Nil(t, topic.ConsumerOffsetUploadInterval)
	assert.Nil(t, topic.PositionsPublishInterval)
	assert.Nil(t, topic.TombstoneGrace)
	assert.Nil(t, topic.PositionsResumeTimeout)
	assert.Nil(t, topic.LongTermRewriteMaxInterval)
	assert.Nil(t, topic.ReadCacheSize)
	assert.Nil(t, topic.ReadAhead)
}

func TestDeserializeToTopic_ReadsTheDurationsOfAGeoTopic(t *testing.T) {
	const nameLenOffset = 32
	stringEntry := func(key, value string) iggcon.HeaderEntry {
		return iggcon.HeaderEntry{
			Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte(key)},
			Value: iggcon.HeaderValue{Kind: iggcon.String, Value: []byte(value)},
		}
	}
	uint64Entry := func(key string, value uint64) iggcon.HeaderEntry {
		return iggcon.HeaderEntry{
			Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte(key)},
			Value: iggcon.HeaderValue{Kind: iggcon.Uint64, Value: binary.LittleEndian.AppendUint64(nil, value)},
		}
	}
	topic := func(topicType string) iggcon.Topic {
		t.Helper()
		payload := make([]byte, nameLenOffset+2)
		payload[nameLenOffset] = 1
		payload[nameLenOffset+1] = 't'
		explicit := iggcon.GetHeadersBytes([]iggcon.HeaderEntry{
			uint64Entry("consumer_offset_upload_interval", 0),
			uint64Entry("tombstone_grace", 3_600_000_000),
			stringEntry("topic_type", topicType),
		})
		payload = binary.LittleEndian.AppendUint32(payload, uint32(len(explicit)))
		payload = append(payload, explicit...)
		payload = binary.LittleEndian.AppendUint32(payload, 0)
		topic, readBytes, err := DeserializeToTopic(payload, 0)
		require.NoError(t, err)
		require.Equal(t, len(payload), readBytes)
		return topic
	}

	geo := topic("geo")
	require.NotNil(t, geo.ConsumerOffsetUploadInterval, "a zero duration is a value")
	assert.Equal(t, iggcon.Duration(0), *geo.ConsumerOffsetUploadInterval)
	require.NotNil(t, geo.TombstoneGrace)
	assert.Equal(t, iggcon.Hour, *geo.TombstoneGrace)
	assert.Nil(t, geo.FreshUploadInterval, "an unset duration leaves the server setting")
	assert.Nil(t, geo.PositionsPublishInterval)
	assert.Nil(t, geo.PositionsResumeTimeout)
	assert.Nil(t, geo.LongTermRewriteMaxInterval)

	normal := topic("normal")
	assert.Nil(t, normal.ConsumerOffsetUploadInterval, "a normal topic has no durations")
	assert.Nil(t, normal.TombstoneGrace)
}

func TestDeserializeToTopic_ReadsTheReadCacheSizesOfAnyTopic(t *testing.T) {
	const nameLenOffset = 32
	stringEntry := func(key, value string) iggcon.HeaderEntry {
		return iggcon.HeaderEntry{
			Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte(key)},
			Value: iggcon.HeaderValue{Kind: iggcon.String, Value: []byte(value)},
		}
	}
	uint64Entry := func(key string, value uint64) iggcon.HeaderEntry {
		return iggcon.HeaderEntry{
			Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte(key)},
			Value: iggcon.HeaderValue{Kind: iggcon.Uint64, Value: binary.LittleEndian.AppendUint64(nil, value)},
		}
	}
	topic := func(entries ...iggcon.HeaderEntry) iggcon.Topic {
		t.Helper()
		payload := make([]byte, nameLenOffset+2)
		payload[nameLenOffset] = 1
		payload[nameLenOffset+1] = 't'
		explicit := iggcon.GetHeadersBytes(entries)
		payload = binary.LittleEndian.AppendUint32(payload, uint32(len(explicit)))
		payload = append(payload, explicit...)
		payload = binary.LittleEndian.AppendUint32(payload, 0)
		topic, readBytes, err := DeserializeToTopic(payload, 0)
		require.NoError(t, err)
		require.Equal(t, len(payload), readBytes)
		return topic
	}

	for _, topicType := range []string{"normal", "geo"} {
		both := topic(
			uint64Entry("read_cache_size", 0),
			uint64Entry("read_ahead", 2<<20),
			stringEntry("topic_type", topicType),
		)
		require.NotNil(t, both.ReadCacheSize, "%s: a zero size is a value", topicType)
		assert.Equal(t, uint64(0), *both.ReadCacheSize, topicType)
		require.NotNil(t, both.ReadAhead, topicType)
		assert.Equal(t, uint64(2<<20), *both.ReadAhead, topicType)

		unset := topic(uint64Entry("read_cache_size", 16<<20), stringEntry("topic_type", topicType))
		require.NotNil(t, unset.ReadCacheSize, topicType)
		assert.Equal(t, uint64(16<<20), *unset.ReadCacheSize, topicType)
		assert.Nil(t, unset.ReadAhead, "%s: an unset size leaves the server setting", topicType)
	}
}

func TestDeserializeToTopic_ReadsTheTopicTypeAndGeoMode(t *testing.T) {
	const nameLenOffset = 32
	stringEntry := func(key, value string) iggcon.HeaderEntry {
		return iggcon.HeaderEntry{
			Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte(key)},
			Value: iggcon.HeaderValue{Kind: iggcon.String, Value: []byte(value)},
		}
	}
	geo := iggcon.GeoModeGeo
	geoTiered := iggcon.GeoModeGeoTiered
	geoLink := iggcon.GeoModeGeoLink
	for _, tc := range []struct {
		name              string
		explicit, derived []iggcon.HeaderEntry
		topicType         iggcon.TopicType
		geoMode           *iggcon.GeoMode
		tieredStorage     bool
	}{
		{
			name:     "a geo_link topic with tiered storage",
			explicit: []iggcon.HeaderEntry{stringEntry("topic_type", "geo"), stringEntry("geo_mode", "geo_link")},
			derived: []iggcon.HeaderEntry{
				iggcon.TieredStorageOption(true),
				stringEntry("durability", "persisted"),
				stringEntry("consumer_offset_durability", "persisted"),
			},
			topicType:     iggcon.TopicTypeGeo,
			geoMode:       &geoLink,
			tieredStorage: true,
		},
		{
			name:      "a geo topic with an explicit mode",
			explicit:  []iggcon.HeaderEntry{stringEntry("topic_type", "geo"), stringEntry("geo_mode", "geo_tiered")},
			topicType: iggcon.TopicTypeGeo,
			geoMode:   &geoTiered,
		},
		{
			name:      "a geo topic with the derived mode",
			explicit:  []iggcon.HeaderEntry{stringEntry("topic_type", "geo")},
			derived:   []iggcon.HeaderEntry{stringEntry("geo_mode", "geo")},
			topicType: iggcon.TopicTypeGeo,
			geoMode:   &geo,
		},
		{
			name:      "a geo topic with a mode this build cannot read",
			explicit:  []iggcon.HeaderEntry{stringEntry("topic_type", "geo"), stringEntry("geo_mode", "geo_future")},
			topicType: iggcon.TopicTypeGeo,
			geoMode:   &geo,
		},
		{
			name:      "a normal topic with a stored mode",
			explicit:  []iggcon.HeaderEntry{stringEntry("geo_mode", "geo")},
			derived:   []iggcon.HeaderEntry{stringEntry("topic_type", "normal")},
			topicType: iggcon.TopicTypeNormal,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := make([]byte, nameLenOffset+2)
			payload[nameLenOffset] = 1
			payload[nameLenOffset+1] = 't'
			explicit := iggcon.GetHeadersBytes(tc.explicit)
			payload = binary.LittleEndian.AppendUint32(payload, uint32(len(explicit)))
			payload = append(payload, explicit...)
			derived := iggcon.GetHeadersBytes(tc.derived)
			payload = binary.LittleEndian.AppendUint32(payload, uint32(len(derived)))
			payload = append(payload, derived...)

			topic, readBytes, err := DeserializeToTopic(payload, 0)

			require.NoError(t, err)
			assert.Equal(t, len(payload), readBytes)
			assert.Equal(t, tc.topicType, topic.TopicType)
			assert.Equal(t, tc.geoMode, topic.GeoMode)
			assert.Equal(t, tc.tieredStorage, topic.TieredStorage)
		})
	}
}

func TestDeserializeToTopic_RejectsEveryTruncationOfTheOptionsBlocks(t *testing.T) {
	const nameLenOffset = 32
	name := "t"
	fixed := make([]byte, nameLenOffset+1+len(name))
	fixed[nameLenOffset] = byte(len(name))
	copy(fixed[nameLenOffset+1:], name)

	options := iggcon.GetHeadersBytes([]iggcon.HeaderEntry{{
		Key:   iggcon.HeaderKey{Kind: iggcon.String, Value: []byte("max_topic_size")},
		Value: iggcon.HeaderValue{Kind: iggcon.Uint64, Value: binary.LittleEndian.AppendUint64(nil, 1<<30)},
	}})
	payload := binary.LittleEndian.AppendUint32(fixed, uint32(len(options)))
	payload = append(payload, options...)
	payload = binary.LittleEndian.AppendUint32(payload, 0)

	_, readBytes, err := DeserializeToTopic(payload, 0)
	require.NoError(t, err)
	require.Equal(t, len(payload), readBytes)

	for i := len(fixed); i < len(payload); i++ {
		_, _, err := DeserializeToTopic(payload[:i], 0)
		assert.Error(t, err, "expected error for truncation at byte %d", i)
	}
}

func TestDeserializeToTopic_RejectsAnOptionsLengthPastTheBuffer(t *testing.T) {
	const nameLenOffset = 32
	name := "t"
	fixed := make([]byte, nameLenOffset+1+len(name))
	fixed[nameLenOffset] = byte(len(name))
	copy(fixed[nameLenOffset+1:], name)

	// Both blocks, because the derived one is read at a position the explicit
	// one computed. Where int is 32 bits, 0xFFFFFFFF converts to -1 and an
	// unguarded decode slices with high < low instead of erroring.
	explicitLies := binary.LittleEndian.AppendUint32(fixed, 0xFFFFFFFF)
	_, _, err := DeserializeToTopic(explicitLies, 0)
	assert.Error(t, err, "an explicit options length of 0xFFFFFFFF must not panic or pass")

	derivedLies := binary.LittleEndian.AppendUint32(fixed, 0)
	derivedLies = binary.LittleEndian.AppendUint32(derivedLies, 0xFFFFFFFF)
	_, _, err = DeserializeToTopic(derivedLies, 0)
	assert.Error(t, err, "a derived options length of 0xFFFFFFFF must not panic or pass")
}

// pinnedPartition is the partition the Rust encoder pins in
// core/binary_protocol/src/responses/topics/get_topic.rs: id 1, members
// [1 3 4] and in-sync members [1 4].
const pinnedPartition = "01000000004cf1238e0100000200000063000000000000000004000000000000640000000000000017000000000000000000000000000000650000000000000003010304020104"

// encodePartition writes the pinned partition's counters under the given id
// and node lists.
func encodePartition(id uint32, members, inSyncMembers []uint8) []byte {
	entry := binary.LittleEndian.AppendUint32(nil, id)
	entry = binary.LittleEndian.AppendUint64(entry, 1710000000000)
	entry = binary.LittleEndian.AppendUint32(entry, 2)
	entry = binary.LittleEndian.AppendUint64(entry, 99)
	entry = binary.LittleEndian.AppendUint64(entry, 1024)
	entry = binary.LittleEndian.AppendUint64(entry, 100)
	entry = binary.LittleEndian.AppendUint64(entry, 23)
	entry = binary.LittleEndian.AppendUint64(entry, 0)
	entry = binary.LittleEndian.AppendUint64(entry, 101)
	entry = append(entry, uint8(len(members)))
	entry = append(entry, members...)
	entry = append(entry, uint8(len(inSyncMembers)))
	return append(entry, inSyncMembers...)
}

// encodeTopicHeader writes a topic named "t" with empty options blocks.
func encodeTopicHeader(partitionsCount uint32) []byte {
	header := binary.LittleEndian.AppendUint32(nil, 9)
	header = binary.LittleEndian.AppendUint64(header, 1710000000000)
	header = binary.LittleEndian.AppendUint32(header, partitionsCount)
	header = binary.LittleEndian.AppendUint64(header, 0)
	header = binary.LittleEndian.AppendUint64(header, 0)
	header = append(header, 1, 't')
	header = binary.LittleEndian.AppendUint32(header, 0)
	return binary.LittleEndian.AppendUint32(header, 0)
}

func TestDeserializePartition_DecodesThePinnedVector(t *testing.T) {
	payload, err := hex.DecodeString(pinnedPartition)
	require.NoError(t, err)
	require.Len(t, payload, 71)

	partition, readBytes, err := DeserializePartition(payload, 0)
	require.NoError(t, err)

	assert.Equal(t, iggcon.PartitionContract{
		Context:       iggcon.PartitionContext{Incarnation: 23, OwnerGeneration: 0, MetadataOp: 101},
		Id:            1,
		MessagesCount: 100,
		CreatedAt:     1710000000000,
		SegmentsCount: 2,
		CurrentOffset: 99,
		SizeBytes:     1024,
		Members:       []uint8{1, 3, 4},
		InSyncMembers: []uint8{1, 4},
	}, partition)
	assert.Equal(t, len(payload), readBytes)
	assert.Equal(t, payload, encodePartition(1, []uint8{1, 3, 4}, []uint8{1, 4}),
		"the test encoder must write the pinned bytes")
}

func TestDeserializePartition_ReadsEmptyNodeListsAsTwoCountBytes(t *testing.T) {
	payload := encodePartition(1, nil, nil)
	require.Len(t, payload, 66)

	partition, readBytes, err := DeserializePartition(payload, 0)
	require.NoError(t, err)
	assert.Equal(t, 66, readBytes)
	assert.Empty(t, partition.Members)
	assert.Empty(t, partition.InSyncMembers)
	assert.Equal(t, uint64(99), partition.CurrentOffset)
}

func TestDeserializePartition_RejectsEveryTruncation(t *testing.T) {
	payload, err := hex.DecodeString(pinnedPartition)
	require.NoError(t, err)

	for length := 0; length < len(payload); length++ {
		_, _, err := DeserializePartition(payload[:length], 0)
		assert.Error(t, err, "a partition truncated to %d bytes must not decode", length)
	}
}

func TestDeserializeTopic_AdvancesByEachPartitionsEncodedLength(t *testing.T) {
	payload := encodeTopicHeader(3)
	payload = append(payload, encodePartition(1, []uint8{1, 3, 4}, []uint8{1, 4})...)
	payload = append(payload, encodePartition(2, nil, nil)...)
	payload = append(payload, encodePartition(3, []uint8{0, 1, 2}, []uint8{0})...)

	details, err := DeserializeTopic(payload)
	require.NoError(t, err)

	require.Len(t, details.Partitions, 3)
	assert.Equal(t, []uint32{1, 2, 3},
		[]uint32{details.Partitions[0].Id, details.Partitions[1].Id, details.Partitions[2].Id})
	assert.Equal(t, []uint8{1, 3, 4}, details.Partitions[0].Members)
	assert.Equal(t, []uint8{1, 4}, details.Partitions[0].InSyncMembers)
	assert.Empty(t, details.Partitions[1].Members)
	assert.Empty(t, details.Partitions[1].InSyncMembers)
	assert.Equal(t, []uint8{0, 1, 2}, details.Partitions[2].Members)
	assert.Equal(t, []uint8{0}, details.Partitions[2].InSyncMembers)
	for _, partition := range details.Partitions {
		assert.Equal(t, uint64(1710000000000), partition.CreatedAt, "partition %d", partition.Id)
		assert.Equal(t, uint64(101), partition.Context.MetadataOp, "partition %d", partition.Id)
	}
}

func TestDeserializeTopic_RejectsABodyShortOfThePartitionsCount(t *testing.T) {
	payload := encodeTopicHeader(2)
	payload = append(payload, encodePartition(1, []uint8{0}, []uint8{0})...)

	_, err := DeserializeTopic(payload)
	assert.Error(t, err, "a declared partition the body does not carry must surface")
}

func TestDeserializeTopic_ReturnsNoTopicForATruncatedHeader(t *testing.T) {
	payload := encodeTopicHeader(0)

	for length := 1; length < len(payload); length++ {
		details, err := DeserializeTopic(payload[:length])
		assert.Error(t, err, "a header truncated to %d bytes must not decode", length)
		assert.Nil(t, details, "a header truncated to %d bytes must return no topic", length)
	}
}

func TestDeserializeTopic_RejectsEveryTruncationOfThePartitions(t *testing.T) {
	payload := encodeTopicHeader(2)
	headerLength := len(payload)
	payload = append(payload, encodePartition(1, []uint8{1, 3, 4}, []uint8{1, 4})...)
	payload = append(payload, encodePartition(2, []uint8{2}, nil)...)

	for length := headerLength; length < len(payload); length++ {
		_, err := DeserializeTopic(payload[:length])
		assert.Error(t, err, "a topic truncated to %d bytes must not decode", length)
	}
}
