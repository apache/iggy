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

func (s *SendMessages) MarshalBinary() ([]byte, error) {
	return s.AppendBinary(nil)
}

// AppendBinary encodes the batch straight into b: [metadata_length u32]
// [stream id][topic id][partitioning][messages_count u32], then one canonical
// batch record: a 256-byte batch header followed by one frame per message.
func (s *SendMessages) AppendBinary(b []byte) ([]byte, error) {
	// The server rejects an empty batch at admission. Refuse it before the
	// wire, matching every other SDK encoder.
	if len(s.Messages) == 0 {
		return b, errors.New("cannot encode an empty message batch")
	}

	s.compressPayloads()

	const frameChecksumSize = 8 // u64 checksum that leads each message frame

	// One reservation holds the whole request, so encoding never regrows b.
	// It also covers the scratch the batch checksum is hashed in, which sits
	// past the request and is never sent.
	b = slices.Grow(b, s.encodedSize()+batch.ChecksumMetaSize+frameChecksumSize*len(s.Messages))

	metadataStart := len(b)
	b = binary.LittleEndian.AppendUint32(b, 0)
	var err error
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

	var originTimestamp uint64
	for i := range s.Messages {
		if i == 0 || s.Messages[i].Header.OriginTimestamp < originTimestamp {
			originTimestamp = s.Messages[i].Header.OriginTimestamp
		}
	}

	headerStart := len(b)
	b = append(b, zeroBatchHeader[:]...)

	blobStart := len(b)
	for i := range s.Messages {
		message := &s.Messages[i]
		// The id sits under the frame checksum, so it must exist before the
		// frame is hashed; the server never mints ids.
		if message.Header.Id == (iggcon.MessageID{}) {
			binary.LittleEndian.PutUint64(message.Header.Id[0:8], rand.Uint64())
			binary.LittleEndian.PutUint64(message.Header.Id[8:16], rand.Uint64())
		}
		// The header lengths and the appended slices must agree, or every
		// message boundary after a mismatch mis-frames; deriving both from
		// the same slice makes the disagreement impossible.
		message.Header.PayloadLength = uint32(len(message.Payload))
		message.Header.UserHeaderLength = uint32(len(message.UserHeaders))
		timestampDelta := message.Header.OriginTimestamp - originTimestamp
		if timestampDelta > math.MaxUint32 {
			return b, fmt.Errorf(
				"message origin timestamp %d runs more than %d microseconds past the batch's earliest %d",
				message.Header.OriginTimestamp, uint64(math.MaxUint32), originTimestamp)
		}

		frameStart := len(b)
		b = binary.LittleEndian.AppendUint64(b, 0)
		b = append(b, message.Header.Id[:]...)
		b = binary.LittleEndian.AppendUint32(b, uint32(i))
		b = binary.LittleEndian.AppendUint32(b, uint32(timestampDelta))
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
	// so they are gathered into the spare capacity past the request instead
	// of into a buffer of their own.
	scratch := batchHeader.AppendChecksumMeta(b[len(b):])
	frame := blobStart
	for i := range s.Messages {
		scratch = append(scratch, b[frame:frame+frameChecksumSize]...)
		frame += batch.MessageHeaderSize + len(s.Messages[i].Payload) + len(s.Messages[i].UserHeaders)
	}
	batchHeader.BatchChecksum = xxh3.Hash(scratch)
	batchHeader.EncodeInto(b[headerStart:blobStart])
	return b, nil
}

// encodedSize is the number of bytes AppendBinary appends. It is read after
// compression has settled every payload length.
func (s *SendMessages) encodedSize() int {
	const (
		metadataLengthSize = 4 // u32 length of the metadata that follows it
		kindAndLengthSize  = 2 // u8 kind and u8 length ahead of an identifier or partitioning value
		messagesCountSize  = 4 // u32 message count that ends the metadata
	)
	size := metadataLengthSize +
		kindAndLengthSize + s.StreamId.Length() +
		kindAndLengthSize + s.TopicId.Length() +
		kindAndLengthSize + len(s.Partitioning.Value) +
		messagesCountSize +
		batch.HeaderSize
	for i := range s.Messages {
		size += batch.MessageHeaderSize + len(s.Messages[i].Payload) + len(s.Messages[i].UserHeaders)
	}
	return size
}

// compressPayloads compresses each payload in place. The header length is
// updated through the slice index: writing it to a range copy would leave the
// wire header claiming the uncompressed length, and the encoder would then
// mis-frame every message that follows.
func (s *SendMessages) compressPayloads() {
	switch s.Compression {
	case iggcon.MESSAGE_COMPRESSION_S2,
		iggcon.MESSAGE_COMPRESSION_S2_BETTER,
		iggcon.MESSAGE_COMPRESSION_S2_BEST:
	default:
		return
	}

	for i := range s.Messages {
		payload := s.Messages[i].Payload
		if len(payload) < 32 {
			continue
		}
		switch s.Compression {
		case iggcon.MESSAGE_COMPRESSION_S2:
			s.Messages[i].Payload = s2.Encode(nil, payload)
		case iggcon.MESSAGE_COMPRESSION_S2_BETTER:
			s.Messages[i].Payload = s2.EncodeBetter(nil, payload)
		case iggcon.MESSAGE_COMPRESSION_S2_BEST:
			s.Messages[i].Payload = s2.EncodeBest(nil, payload)
		}
		s.Messages[i].Header.PayloadLength = uint32(len(s.Messages[i].Payload))
	}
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
