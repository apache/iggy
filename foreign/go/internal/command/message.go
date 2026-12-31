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
	"sync"
	"time"

	"github.com/apache/iggy/foreign/go/contracts"
	"github.com/apache/iggy/foreign/go/internal/batch"
	"github.com/zeebo/xxh3"
)

type SendMessages struct {
	StreamId     iggcon.Identifier    `json:"streamId"`
	TopicId      iggcon.Identifier    `json:"topicId"`
	Partitioning iggcon.Partitioning  `json:"partitioning"`
	Messages     []iggcon.IggyMessage `json:"messages"`
}

func (s *SendMessages) Code() Code {
	return SendMessagesCode
}

const (
	frameChecksumSize = 8 // u64 checksum that leads each message frame
	// checksumBlockSize is the size of the block that the frame checksums of a
	// batch are hashed through.
	checksumBlockSize = 1024
)

var idGenPool = sync.Pool{
	New: func() any {
		return rand.NewPCG(rand.Uint64(), rand.Uint64())
	},
}

func nextMessageID(rng *rand.PCG, id *iggcon.MessageID) {
	for {
		lo := rng.Uint64()
		hi := rng.Uint64()
		if lo != 0 || hi != 0 {
			binary.LittleEndian.PutUint64(id[0:8], lo)
			binary.LittleEndian.PutUint64(id[8:16], hi)
			return
		}
	}
}

// AssignMessageID sets a random id in place of a zero one.
func AssignMessageID(id *iggcon.MessageID) {
	if *id == (iggcon.MessageID{}) {
		rng := idGenPool.Get().(*rand.PCG)
		nextMessageID(rng, id)
		idGenPool.Put(rng)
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

	startLen := len(b)
	size, originTimestamp, err := s.measure(startLen)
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
	blobStart := headerStart + batch.HeaderSize
	totalEnd := startLen + size
	b = b[:totalEnd]

	batchHeader := batch.Header{
		OriginTimestamp: originTimestamp,
		BatchLength:     uint64(totalEnd - headerStart),
		MessageCount:    uint32(len(s.Messages)),
	}
	// Hash the batch header meta fields followed by each frame checksum in the
	// same pass that writes the frames, avoiding a second walk over the buffer.
	var hasher xxh3.Hasher
	var block [checksumBlockSize]byte
	gathered := batchHeader.AppendChecksumMeta(block[:0])
	streamed := false
	var rng *rand.PCG

	pos := blobStart
	for i := range s.Messages {
		message := &s.Messages[i]
		// The id sits under the frame checksum, so it must exist before the
		// frame is hashed; the server never mints ids. It is set on the
		// caller's message, so a second send of the batch keeps the id.
		if message.Header.Id == (iggcon.MessageID{}) {
			if rng == nil {
				rng = idGenPool.Get().(*rand.PCG)
			}
			nextMessageID(rng, &message.Header.Id)
		}
		// The header lengths and the written slices must agree, or every
		// message boundary after a mismatch mis-frames; deriving both from
		// the same slice makes the disagreement impossible.
		payloadLen := len(message.Payload)
		headersLen := len(message.UserHeaders)
		message.Header.PayloadLength = uint32(payloadLen)
		message.Header.UserHeaderLength = uint32(headersLen)

		hdr := b[pos : pos+batch.MessageHeaderSize]
		_ = hdr[batch.MessageHeaderSize-1]
		copy(hdr[8:24], message.Header.Id[:])
		binary.LittleEndian.PutUint32(hdr[24:28], uint32(i))
		binary.LittleEndian.PutUint32(hdr[28:32], uint32(message.Header.OriginTimestamp-originTimestamp))
		binary.LittleEndian.PutUint32(hdr[32:36], uint32(headersLen))
		binary.LittleEndian.PutUint32(hdr[36:40], uint32(payloadLen))
		binary.LittleEndian.PutUint64(hdr[40:48], 0)

		payloadStart := pos + batch.MessageHeaderSize
		payloadEnd := payloadStart + payloadLen
		frameEnd := payloadEnd + headersLen
		copy(b[payloadStart:payloadEnd], message.Payload)
		if headersLen > 0 {
			copy(b[payloadEnd:frameEnd], message.UserHeaders)
		}

		checksum := xxh3.Hash(b[pos+frameChecksumSize : frameEnd])
		binary.LittleEndian.PutUint64(hdr[0:8], checksum)
		message.Header.Checksum = checksum

		if len(gathered)+frameChecksumSize > len(block) {
			_, _ = hasher.Write(gathered)
			gathered = block[:0]
			streamed = true
		}
		gathered = binary.LittleEndian.AppendUint64(gathered, checksum)
		pos = frameEnd
	}
	if rng != nil {
		idGenPool.Put(rng)
	}
	if streamed {
		_, _ = hasher.Write(gathered)
		batchHeader.BatchChecksum = hasher.Sum64()
	} else {
		batchHeader.BatchChecksum = xxh3.Hash(gathered)
	}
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
// longer than a slice can be.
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
