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
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/batch"
	"github.com/klauspost/compress/s2"
	"github.com/zeebo/xxh3"
)

type SendMessages struct {
	Compression iggcon.IggyMessageCompression

	StreamId     iggcon.Identifier    `json:"streamId"`
	TopicId      iggcon.Identifier    `json:"topicId"`
	Partitioning iggcon.Partitioning  `json:"partitioning"`
	Messages     []iggcon.IggyMessage `json:"messages"`
}

func (s *SendMessages) Code() Code {
	return SendMessagesCode
}

// zeroBatchHeader is the blank batch header reserved ahead of the message
// frames and backpatched once every frame checksum is known.
var zeroBatchHeader [batch.HeaderSize]byte

const (
	frameChecksumSize = 8 // u64 checksum that leads each message frame
	// checksumBlockSize is the size of the block that the frame checksums of a
	// batch are hashed through.
	checksumBlockSize = 1024
)

// AssignMessageID sets a random id in place of a zero one.
func AssignMessageID(id *iggcon.MessageID) {
	if *id == (iggcon.MessageID{}) {
		binary.LittleEndian.PutUint64(id[0:8], rand.Uint64())
		binary.LittleEndian.PutUint64(id[8:16], rand.Uint64())
	}
}

func (s *SendMessages) MarshalBinary() ([]byte, error) {
	return s.AppendBinary(nil)
}

// AppendBinary encodes the batch straight into b: [metadata_length u32]
// [stream id][topic id][partitioning][messages_count u32], then one canonical
// batch record: a 256-byte batch header followed by one frame per message.
func (s *SendMessages) AppendBinary(b []byte) ([]byte, error) {
	return s.AppendBinaryWithin(b, math.MaxInt)
}

// AppendBinaryWithin is AppendBinary for a buffer of a pool that takes back
// at most ceiling bytes of capacity. A request that fits within ceiling
// leaves b within it, so the pool takes the buffer back.
func (s *SendMessages) AppendBinaryWithin(b []byte, ceiling int) ([]byte, error) {
	// The server rejects an empty batch at admission. Refuse it before the
	// wire, matching every other SDK encoder.
	if len(s.Messages) == 0 {
		return b, errors.New("cannot encode an empty message batch")
	}

	// Compression replaces s.Messages with a copy.
	callerMessages := s.Messages
	if err := s.compressPayloads(); err != nil {
		return b, err
	}

	size, originTimestamp, err := s.measure(len(b))
	if err != nil {
		return b, err
	}
	// One reservation holds the whole request, so encoding never regrows b.
	b = reserve(b, size, ceiling)

	metadataStart := len(b)
	b = binary.LittleEndian.AppendUint32(b, 0)
	if b, err = s.StreamId.AppendBinary(b); err != nil {
		return b, err
	}
	if b, err = s.TopicId.AppendBinary(b); err != nil {
		return b, err
	}
	if b, err = s.Partitioning.AppendBinary(b); err != nil {
		return b, err
	}
	b = binary.LittleEndian.AppendUint32(b, uint32(len(s.Messages)))
	metadataLength := len(b) - metadataStart - 4
	binary.LittleEndian.PutUint32(b[metadataStart:], uint32(metadataLength))

	headerStart := len(b)
	b = append(b, zeroBatchHeader[:]...)

	blobStart := len(b)
	for i := range s.Messages {
		message := &s.Messages[i]
		// The id sits under the frame checksum, so it must exist before the
		// frame is hashed; the server never mints ids. The caller's message
		// gets it too, so a second send of the batch keeps the id.
		if message.Header.Id == (iggcon.MessageID{}) {
			AssignMessageID(&message.Header.Id)
			callerMessages[i].Header.Id = message.Header.Id
		}
		// The header lengths and the appended slices must agree, or every
		// message boundary after a mismatch mis-frames; deriving both from
		// the same slice makes the disagreement impossible.
		message.Header.PayloadLength = uint32(len(message.Payload))
		message.Header.UserHeaderLength = uint32(len(message.UserHeaders))

		frameStart := len(b)
		b = binary.LittleEndian.AppendUint64(b, 0)
		b = append(b, message.Header.Id[:]...)
		b = binary.LittleEndian.AppendUint32(b, uint32(i))
		b = binary.LittleEndian.AppendUint32(b, uint32(message.Header.OriginTimestamp-originTimestamp))
		b = binary.LittleEndian.AppendUint32(b, message.Header.UserHeaderLength)
		b = binary.LittleEndian.AppendUint32(b, message.Header.PayloadLength)
		b = binary.LittleEndian.AppendUint64(b, 0)
		b = append(b, message.Payload...)
		b = append(b, message.UserHeaders...)

		checksum := xxh3.Hash(b[frameStart+frameChecksumSize:])
		binary.LittleEndian.PutUint64(b[frameStart:], checksum)
		message.Header.Checksum = checksum
	}

	batchHeader := batch.Header{
		OriginTimestamp: originTimestamp,
		BatchLength:     uint64(batch.HeaderSize + len(b) - blobStart),
		MessageCount:    uint32(len(s.Messages)),
	}
	// The batch checksum hashes the header meta fields and then every frame
	// checksum. Those sit at the head of each frame, apart from one another,
	// so they are gathered into a block on the stack and hashed from there. A
	// buffer that holds all of them grows with the message count.
	var hasher xxh3.Hasher
	var block [checksumBlockSize]byte
	gathered := batchHeader.AppendChecksumMeta(block[:0])
	frame := blobStart
	for i := range s.Messages {
		if len(gathered)+frameChecksumSize > len(block) {
			_, _ = hasher.Write(gathered)
			gathered = block[:0]
		}
		gathered = append(gathered, b[frame:frame+frameChecksumSize]...)
		frame += batch.MessageHeaderSize + len(s.Messages[i].Payload) + len(s.Messages[i].UserHeaders)
	}
	_, _ = hasher.Write(gathered)
	batchHeader.BatchChecksum = hasher.Sum64()
	batchHeader.EncodeInto(b[headerStart:blobStart])
	return b, nil
}

// SendMessagesFixedSize is the number of bytes that a SendMessages request
// takes besides the payloads and the user headers of its messages: the
// metadata, the batch header and the header of each message.
func SendMessagesFixedSize(streamId, topicId iggcon.Identifier, partitioningLength, messagesCount int) uint64 {
	const (
		metadataLengthSize = 4 // u32 length of the metadata that follows it
		kindAndLengthSize  = 2 // u8 kind and u8 length ahead of an identifier or partitioning value
		messagesCountSize  = 4 // u32 message count that ends the metadata
	)
	return metadataLengthSize +
		kindAndLengthSize + uint64(streamId.Length()) +
		kindAndLengthSize + uint64(topicId.Length()) +
		kindAndLengthSize + uint64(partitioningLength) +
		messagesCountSize +
		batch.HeaderSize +
		batch.MessageHeaderSize*uint64(messagesCount)
}

// measure is the sizing pass, which runs before any byte is reserved. It
// returns the number of bytes AppendBinary appends behind the prologue bytes
// that the buffer already holds, and the earliest origin timestamp of the
// batch. It refuses a batch that has no encoding: one whose timestamps lie
// further apart than the u32 delta of a frame holds, and one whose request is
// longer than a slice can be. It runs after compression has settled every
// payload length.
func (s *SendMessages) measure(prologue int) (int, uint64, error) {
	// The sum runs in uint64. Payloads can share their bytes, so on a 32-bit
	// platform the lengths of a batch that fits in memory add up past an int.
	end := uint64(prologue) +
		SendMessagesFixedSize(s.StreamId, s.TopicId, len(s.Partitioning.Value), len(s.Messages))
	earliest, latest := s.Messages[0].Header.OriginTimestamp, s.Messages[0].Header.OriginTimestamp
	for i := range s.Messages {
		message := &s.Messages[i]
		earliest = min(earliest, message.Header.OriginTimestamp)
		latest = max(latest, message.Header.OriginTimestamp)
		// Each step adds one length to a sum that still fits an int, so the
		// sum never wraps.
		if end <= math.MaxInt {
			end += uint64(len(message.Payload))
		}
		if end <= math.MaxInt {
			end += uint64(len(message.UserHeaders))
		}
	}
	if latest-earliest > math.MaxUint32 {
		return 0, 0, fmt.Errorf(
			"message origin timestamp %d runs more than %d microseconds past the batch's earliest %d",
			latest, uint64(math.MaxUint32), earliest)
	}
	if end > math.MaxInt {
		return 0, 0, fmt.Errorf("a batch of %d messages is longer than a request can be", len(s.Messages))
	}
	return int(end) - prologue, earliest, nil
}

// reserve returns b with room for size more bytes. A buffer that is too short
// grows by a quarter at least, so a run of batches that each grow a little
// does not allocate for every batch. That quarter stops at ceiling when the
// request fits within it. The caller guarantees that len(b)+size fits an int.
func reserve(b []byte, size, ceiling int) []byte {
	need := len(b) + size
	if need <= cap(b) {
		return b
	}
	quarter := min(cap(b)/4, math.MaxInt-cap(b))
	capacity := max(need, cap(b)+quarter)
	if need <= ceiling {
		capacity = min(capacity, ceiling)
	}
	grown := make([]byte, len(b), capacity)
	copy(grown, b)
	return grown
}

// compressPayloads compresses each payload except an empty one. The poll
// decoder decompresses every other payload, so one sent raw would fail the
// poll. It works on a copy of the messages: the caller owns the slice, and a
// second send of the batch would compress the payloads twice. The header
// length is updated through the slice index: writing it to a range copy would
// leave the wire header claiming the uncompressed length, and the encoder
// would then mis-frame every message that follows.
//
// Compression makes a payload that does not compress longer. One that ends up
// above iggcon.MaxPayloadSize fails with ierror.ErrTooBigMessagePayload, since
// its record can be longer than a consumer accepts.
func (s *SendMessages) compressPayloads() error {
	if !Compresses(s.Compression) {
		return nil
	}

	s.Messages = slices.Clone(s.Messages)
	for i := range s.Messages {
		payload, err := CompressPayload(s.Compression, nil, s.Messages[i].Payload)
		if err != nil {
			return err
		}
		s.Messages[i].Payload = payload
		s.Messages[i].Header.PayloadLength = uint32(len(payload))
	}
	return nil
}

// Compresses reports whether compression changes the payloads of a batch.
func Compresses(compression iggcon.IggyMessageCompression) bool {
	switch compression {
	case iggcon.MESSAGE_COMPRESSION_S2,
		iggcon.MESSAGE_COMPRESSION_S2_BETTER,
		iggcon.MESSAGE_COMPRESSION_S2_BEST:
		return true
	default:
		return false
	}
}

// CompressPayload compresses one payload as compressPayloads describes. The
// result lies in dst if dst has room for the longest output of the payload,
// and in a new slice otherwise. A payload that stays as it is comes back as
// the same slice.
func CompressPayload(compression iggcon.IggyMessageCompression, dst, payload []byte) ([]byte, error) {
	if len(payload) == 0 {
		return payload, nil
	}
	switch compression {
	case iggcon.MESSAGE_COMPRESSION_S2:
		payload = s2.Encode(dst, payload)
	case iggcon.MESSAGE_COMPRESSION_S2_BETTER:
		payload = s2.EncodeBetter(dst, payload)
	case iggcon.MESSAGE_COMPRESSION_S2_BEST:
		payload = s2.EncodeBest(dst, payload)
	default:
		return payload, nil
	}
	if len(payload) > iggcon.MaxPayloadSize {
		return nil, ierror.ErrTooBigMessagePayload
	}
	return payload, nil
}

type PollMessages struct {
	StreamId    iggcon.Identifier      `json:"streamId"`
	TopicId     iggcon.Identifier      `json:"topicId"`
	Consumer    iggcon.Consumer        `json:"consumer"`
	PartitionId *uint32                `json:"partitionId"`
	Strategy    iggcon.PollingStrategy `json:"pollingStrategy"`
	Count       uint32                 `json:"count"`
	AutoCommit  bool                   `json:"autoCommit"`
	// Deferred makes the poll a deferred poll, which the server holds until
	// its limits are met.
	Deferred *iggcon.DeferredPollOptions `json:"deferred"`
}

func (m *PollMessages) Code() Code {
	if m.Deferred != nil {
		return PollMessagesDeferredCode
	}
	return PollMessagesCode
}

func (m *PollMessages) AppendBinary(b []byte) ([]byte, error) {
	b, err := appendPollTarget(b, m.Consumer, m.StreamId, m.TopicId)
	if err != nil {
		return nil, err
	}
	if m.PartitionId != nil {
		b = append(b, 1)
		b = binary.LittleEndian.AppendUint32(b, *m.PartitionId)
	} else {
		b = append(b, 0, 0, 0, 0, 0)
	}
	b = append(b, byte(m.Strategy.Kind))
	b = binary.LittleEndian.AppendUint64(b, m.Strategy.Value)
	b = binary.LittleEndian.AppendUint32(b, m.Count)
	if m.AutoCommit {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	if m.Deferred != nil {
		b = binary.LittleEndian.AppendUint64(b, Micros(m.Deferred.MaxWait))
		b = binary.LittleEndian.AppendUint32(b, m.Deferred.MinCount)
		b = binary.LittleEndian.AppendUint32(b, m.Deferred.MaxBytes)
		b = binary.LittleEndian.AppendUint64(b, Micros(m.Deferred.RequestTimeout))
	}
	return b, nil
}

func (m *PollMessages) MarshalBinary() ([]byte, error) {
	return m.AppendBinary(nil)
}

// FetchMessages reads the targets of one primary in one deferred request.
// Each target carries its own cap and partition fence, so the request header
// names only the metadata that the session saw.
type FetchMessages struct {
	StreamId   iggcon.Identifier
	TopicId    iggcon.Identifier
	Consumer   iggcon.Consumer
	Targets    []FetchTarget
	Count      uint32
	AutoCommit bool
	Options    iggcon.DeferredPollOptions
}

// FetchTarget is a fetch target with its cap, the most record bytes that its
// section holds. Its fence is Strategy.Context, zero without one.
type FetchTarget struct {
	iggcon.FetchMessagesTarget
	MaxBytes uint32
}

func (m *FetchMessages) Code() Code {
	return FetchMessagesCode
}

func (m *FetchMessages) AppendBinary(b []byte) ([]byte, error) {
	b, err := appendPollTarget(b, m.Consumer, m.StreamId, m.TopicId)
	if err != nil {
		return nil, err
	}
	b = binary.LittleEndian.AppendUint64(b, Micros(m.Options.MaxWait))
	b = binary.LittleEndian.AppendUint64(b, Micros(m.Options.RequestTimeout))
	b = binary.LittleEndian.AppendUint32(b, m.Options.MinCount)
	b = binary.LittleEndian.AppendUint32(b, m.Count)
	b = binary.LittleEndian.AppendUint32(b, m.Options.MaxBytes)
	if m.AutoCommit {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = binary.LittleEndian.AppendUint32(b, uint32(len(m.Targets)))
	for _, target := range m.Targets {
		var fence iggcon.PartitionContext
		if target.Strategy.Context != nil {
			fence = *target.Strategy.Context
		}
		b = binary.LittleEndian.AppendUint32(b, target.PartitionId)
		b = append(b, byte(target.Strategy.Kind))
		b = binary.LittleEndian.AppendUint64(b, target.Strategy.Value)
		b = binary.LittleEndian.AppendUint32(b, target.MaxBytes)
		b = binary.LittleEndian.AppendUint64(b, fence.Incarnation)
		b = binary.LittleEndian.AppendUint64(b, fence.OwnerGeneration)
	}
	return b, nil
}

func (m *FetchMessages) MarshalBinary() ([]byte, error) {
	return m.AppendBinary(nil)
}

// appendPollTarget writes the consumer, the stream and the topic that start a
// poll and a fetch.
func appendPollTarget(b []byte, consumer iggcon.Consumer, streamId, topicId iggcon.Identifier) ([]byte, error) {
	b = append(b, byte(consumer.Kind))
	var err error
	if b, err = consumer.Id.AppendBinary(b); err != nil {
		return nil, err
	}
	if b, err = streamId.AppendBinary(b); err != nil {
		return nil, err
	}
	if b, err = topicId.AppendBinary(b); err != nil {
		return nil, err
	}
	return b, nil
}

// Micros is a duration of deferred poll options as the wire carries it. The
// options are validated before they are encoded, so the duration is never
// negative.
func Micros(duration time.Duration) uint64 {
	return uint64(duration / time.Microsecond)
}
