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
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"sort"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/batch"
	"github.com/klauspost/compress/s2"
)

func truncatedPayloadError(function string, need, got int) error {
	return fmt.Errorf("%w: %s: need at least %d bytes, got %d", ierror.ErrTruncatedPayload, function, need, got)
}

func malformedPayloadError(function string, reason string) error {
	return fmt.Errorf("%w: %s: %s", ierror.ErrMalformedPayload, function, reason)
}

const logInResponseFixedSize = 4

func DeserializeLogInResponse(payload []byte) (*iggcon.IdentityInfo, error) {
	if len(payload) < logInResponseFixedSize {
		return nil, truncatedPayloadError("DeserializeLogInResponse", logInResponseFixedSize, len(payload))
	}
	userId := binary.LittleEndian.Uint32(payload[0:4])
	return &iggcon.IdentityInfo{
		UserId: userId,
	}, nil
}

const consumerOffsetInfoFixedSize = 20 // partition_id: u32 (4) + current_offset: u64 (8) + stored_offset: u64 (8)

func DeserializeOffset(payload []byte) (*iggcon.ConsumerOffsetInfo, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	if len(payload) < consumerOffsetInfoFixedSize {
		return nil, truncatedPayloadError("DeserializeOffset", consumerOffsetInfoFixedSize, len(payload))
	}

	partitionId := binary.LittleEndian.Uint32(payload[0:4])
	currentOffset := binary.LittleEndian.Uint64(payload[4:12])
	storedOffset := binary.LittleEndian.Uint64(payload[12:20])

	return &iggcon.ConsumerOffsetInfo{
		PartitionId:   partitionId,
		CurrentOffset: currentOffset,
		StoredOffset:  storedOffset,
	}, nil
}

func DeserializeStream(payload []byte) (*iggcon.StreamDetails, error) {
	stream, pos, err := DeserializeToStream(payload, 0)
	if err != nil {
		return nil, err
	}
	// Count-driven: a topic element carries variable-length options blocks,
	// so "consume until the buffer ends" no longer delimits it. The declared
	// count is an unvalidated wire u32, so the allocation hint is capped by
	// what the remaining body could possibly hold.
	topics := make([]iggcon.Topic, 0, boundedCapacity(stream.TopicsCount, len(payload)-pos, topicMinimumSize))
	for i := uint32(0); i < stream.TopicsCount; i++ {
		topic, readBytes, err := DeserializeToTopic(payload, pos)
		if err != nil {
			return nil, err
		}
		topics = append(topics, topic)
		pos += readBytes
	}

	sort.Slice(topics, func(i, j int) bool {
		return topics[i].Id < topics[j].Id
	})

	return &iggcon.StreamDetails{
		Stream: stream,
		Topics: topics,
	}, nil
}

const streamFixedSize = 4 + 8 + 4 + 8 + 8 + 1 // 33 bytes: id + created_at + topics_count + size_bytes + messages_count + name_len

func DeserializeToStream(payload []byte, position int) (iggcon.Stream, int, error) {
	remaining := len(payload) - position
	if remaining < streamFixedSize {
		return iggcon.Stream{}, 0, fmt.Errorf(
			"not enough data to read stream header: need %d bytes, got %d",
			streamFixedSize, remaining)
	}

	id := binary.LittleEndian.Uint32(payload[position : position+4])
	createdAt := binary.LittleEndian.Uint64(payload[position+4 : position+12])
	topicsCount := binary.LittleEndian.Uint32(payload[position+12 : position+16])
	sizeBytes := binary.LittleEndian.Uint64(payload[position+16 : position+24])
	messagesCount := binary.LittleEndian.Uint64(payload[position+24 : position+32])
	nameLength := int(payload[position+32])

	if remaining < streamFixedSize+nameLength {
		return iggcon.Stream{}, 0, fmt.Errorf(
			"not enough data to read stream name: need %d bytes, got %d",
			streamFixedSize+nameLength, remaining)
	}

	name := string(payload[position+33 : position+33+nameLength])

	readBytes := streamFixedSize + nameLength
	options, optionsSize, err := deserializeOptions(payload, position+readBytes)
	if err != nil {
		return iggcon.Stream{}, 0, fmt.Errorf("failed to read stream options: %w", err)
	}
	readBytes += optionsSize
	derivedOptions, derivedSize, err := deserializeOptions(payload, position+readBytes)
	if err != nil {
		return iggcon.Stream{}, 0, fmt.Errorf("failed to read stream derived options: %w", err)
	}
	readBytes += derivedSize

	return iggcon.Stream{
		Id:             id,
		TopicsCount:    topicsCount,
		Name:           name,
		SizeBytes:      sizeBytes,
		MessagesCount:  messagesCount,
		CreatedAt:      createdAt,
		Options:        options,
		DerivedOptions: derivedOptions,
	}, readBytes, nil
}

// deserializeOptions reads a u32-length-prefixed options TLV block at
// position and returns the decoded options with the total bytes consumed
// (prefix included). A zero-length block decodes to a nil map.
func deserializeOptions(payload []byte, position int) (map[string]iggcon.HeaderValue, int, error) {
	block, consumed, err := readLengthPrefixed(payload, position, "options block")
	if err != nil {
		return nil, 0, err
	}
	if len(block) == 0 {
		return nil, consumed, nil
	}

	entries, err := iggcon.DeserializeHeaders(block)
	if err != nil {
		return nil, 0, err
	}
	options := make(map[string]iggcon.HeaderValue, len(entries))
	for _, entry := range entries {
		options[string(entry.Key.Value)] = entry.Value
	}
	return options, consumed, nil
}

// pollPrefixLength includes partition, offset, count and the captured context.
const pollPrefixLength = 16 + iggcon.PartitionContextSize

// DeserializeFetchMessagesResponse decodes a poll reply: the 40-byte prefix
// followed by batch records ([256-byte batch header][frames]) walked by their
// batch length, with each frame's deltas resolved to absolute values. A
// truncated body is a decode error rather than a shorter batch: silently
// dropping the tail would let a consumer that commits CurrentOffset skip
// messages it never saw. Uncompressed payloads and user headers alias the
// reply buffer; retaining those slices pins it. S2 payloads are copied.
func DeserializeFetchMessagesResponse(payload []byte, compression iggcon.IggyMessageCompression) (*iggcon.PolledMessage, error) {
	if len(payload) == 0 {
		return &iggcon.PolledMessage{
			PartitionId:   0,
			CurrentOffset: 0,
			Messages:      make([]iggcon.IggyMessage, 0),
		}, nil
	}

	length := len(payload)
	if length < pollPrefixLength {
		return nil, fmt.Errorf("poll response: %d bytes is short of the reply prefix", length)
	}
	partitionId := binary.LittleEndian.Uint32(payload[0:4])
	currentOffset := binary.LittleEndian.Uint64(payload[4:12])
	messagesCount := binary.LittleEndian.Uint32(payload[12:16])
	var partitionContext iggcon.PartitionContext
	if err := partitionContext.UnmarshalBinary(payload[16:pollPrefixLength]); err != nil {
		return nil, err
	}
	messages, err := decodeRecords("poll response", payload[pollPrefixLength:], messagesCount, compression)
	if err != nil {
		return nil, err
	}

	return &iggcon.PolledMessage{
		PartitionId:   partitionId,
		CurrentOffset: currentOffset,
		Messages:      messages,
		MessageCount:  messagesCount,
		Context:       partitionContext,
	}, nil
}

// The fields of a section header of a fetch reply, by offset: partition id,
// status, current offset, message count, partition context, next offset and
// records length.
const (
	sectionStatusAt        = 4
	sectionCurrentOffsetAt = 8
	sectionMessageCountAt  = 16
	sectionContextAt       = 20
	sectionNextOffsetAt    = sectionContextAt + iggcon.PartitionContextSize
	sectionRecordsLengthAt = sectionNextOffsetAt + 8
	fetchSectionHeaderSize = sectionRecordsLengthAt + 4
	fetchSectionsCountSize = 4
)

// DeserializeFetchSections decodes a fetch reply,
// [sections_count u32][section header x n][records of each section], into
// its sections in reply order. The records of each section stay encoded and
// alias payload, and each section keeps compression for their decode. A
// refused section carries a nonzero status and no records, and the records
// of all sections fill the body exactly.
func DeserializeFetchSections(payload []byte, compression iggcon.IggyMessageCompression) ([]iggcon.FetchMessagesSection, error) {
	if len(payload) < fetchSectionsCountSize {
		return nil, fmt.Errorf("fetch response: %d bytes is short of the section count", len(payload))
	}
	count := binary.LittleEndian.Uint32(payload)
	if count > iggcon.MaxPartitionsPerRequest {
		return nil, fmt.Errorf("fetch response: %d sections exceed %d", count, iggcon.MaxPartitionsPerRequest)
	}
	records := fetchSectionsCountSize + int(count)*fetchSectionHeaderSize
	if len(payload) < records {
		return nil, fmt.Errorf("fetch response: %d section headers do not fit %d bytes", count, len(payload))
	}
	sections := make([]iggcon.FetchMessagesSection, 0, count)
	for header := payload[fetchSectionsCountSize:records]; len(header) > 0; header = header[fetchSectionHeaderSize:] {
		section := iggcon.FetchMessagesSection{
			PartitionId:   binary.LittleEndian.Uint32(header),
			CurrentOffset: binary.LittleEndian.Uint64(header[sectionCurrentOffsetAt:]),
			MessageCount:  binary.LittleEndian.Uint32(header[sectionMessageCountAt:]),
			NextOffset:    binary.LittleEndian.Uint64(header[sectionNextOffsetAt:]),
			Compression:   compression,
		}
		if err := section.Context.UnmarshalBinary(header[sectionContextAt:sectionNextOffsetAt]); err != nil {
			return nil, err
		}
		length := binary.LittleEndian.Uint32(header[sectionRecordsLengthAt:])
		if status := binary.LittleEndian.Uint32(header[sectionStatusAt:]); status != 0 {
			if length != 0 {
				return nil, fmt.Errorf("fetch response: refused partition %d carries %d record bytes", section.PartitionId, length)
			}
			section.Err = ierror.FromCode(ierror.Code(status))
		}
		if uint64(length) > uint64(len(payload)-records) {
			return nil, fmt.Errorf("fetch response: %d record bytes of partition %d overrun the body", length, section.PartitionId)
		}
		section.Records = payload[records : records+int(length)]
		records += int(length)
		sections = append(sections, section)
	}
	if records != len(payload) {
		return nil, fmt.Errorf("fetch response: %d bytes follow the last section", len(payload)-records)
	}
	return sections, nil
}

// DeserializeSectionMessages decodes the records of a served fetch section
// as DeserializeFetchMessagesResponse decodes a poll reply, with the
// compression of the section and the same aliasing. A refused section
// returns its Err.
func DeserializeSectionMessages(section iggcon.FetchMessagesSection) (*iggcon.PolledMessage, error) {
	if section.Err != nil {
		return nil, section.Err
	}
	messages, err := decodeRecords("fetch section", section.Records, section.MessageCount, section.Compression)
	if err != nil {
		return nil, err
	}
	return &iggcon.PolledMessage{
		PartitionId:   section.PartitionId,
		CurrentOffset: section.CurrentOffset,
		Messages:      messages,
		MessageCount:  section.MessageCount,
		Context:       section.Context,
	}, nil
}

// decodeRecords decodes the batch records of the reply named reply, which
// declares messagesCount messages.
func decodeRecords(reply string, records []byte, messagesCount uint32, compression iggcon.IggyMessageCompression) ([]iggcon.IggyMessage, error) {
	length := len(records)
	// The declared count is server-controlled; the allocation hint is capped
	// by what the body could possibly hold.
	maxMessages := length / batch.MessageHeaderSize
	if int(messagesCount) < maxMessages {
		maxMessages = int(messagesCount)
	}
	messages := make([]iggcon.IggyMessage, 0, maxMessages)
	position := 0
	for position < length {
		record, err := batch.DecodeHeader(records[position:])
		if err != nil {
			return nil, fmt.Errorf("%s: %w", reply, err)
		}
		if record.BatchLength > uint64(length-position) {
			return nil, fmt.Errorf(
				"%s: batch record of %d bytes overruns the body", reply, record.BatchLength)
		}
		recordEnd := position + int(record.BatchLength)
		cursor := position + batch.HeaderSize
		for cursor < recordEnd {
			frame, err := batch.DecodeMessageHeader(records[cursor:recordEnd])
			if err != nil {
				return nil, fmt.Errorf("%s: %w", reply, err)
			}
			payloadStart := cursor + batch.MessageHeaderSize
			payloadEnd := payloadStart + int(frame.PayloadLength)
			userHeadersEnd := payloadEnd + int(frame.UserHeadersLength)
			if userHeadersEnd > recordEnd {
				return nil, fmt.Errorf(
					"%s: message of %d payload and %d user-header bytes overruns the batch record",
					reply, frame.PayloadLength, frame.UserHeadersLength)
			}
			payloadSlice := records[payloadStart:payloadEnd]
			var userHeaders []byte
			if frame.UserHeadersLength > 0 {
				userHeaders = records[payloadEnd:userHeadersEnd]
			}
			cursor = userHeadersEnd

			switch compression {
			case iggcon.MESSAGE_COMPRESSION_S2, iggcon.MESSAGE_COMPRESSION_S2_BETTER, iggcon.MESSAGE_COMPRESSION_S2_BEST:
				// S2 output is never 0 bytes, so an empty payload was sent raw
				// and s2.Decode would refuse it as corrupt. A fresh slice keeps
				// it apart from the reply, as a decoded payload is: the view's
				// spare capacity runs into the user headers.
				if len(payloadSlice) == 0 {
					payloadSlice = []byte{}
				} else {
					payloadSlice, err = s2.Decode(nil, payloadSlice)
					if err != nil {
						return nil, fmt.Errorf("failed to decode s2 payload: %w", err)
					}
				}
			}

			messages = append(messages, iggcon.IggyMessage{
				Header: iggcon.MessageHeader{
					Checksum: frame.Checksum,
					Id:       iggcon.MessageID(frame.Id),
					// A record may be a server-sliced view of a larger stored
					// batch: BaseOffset stays put and the first frame's delta
					// positions it, so the sum is the absolute offset either way.
					Offset: record.BaseOffset + uint64(frame.OffsetDelta),
					// Broker append time is stamped once per batch; the
					// per-message delta applies to OriginTimestamp only.
					Timestamp:        record.BaseTimestamp,
					OriginTimestamp:  record.OriginTimestamp + uint64(frame.TimestampDelta),
					UserHeaderLength: frame.UserHeadersLength,
					PayloadLength:    frame.PayloadLength,
				},
				Payload:     payloadSlice,
				UserHeaders: userHeaders,
			})
		}
		position = recordEnd
	}
	if uint32(len(messages)) != messagesCount {
		return nil, fmt.Errorf(
			"%s: %d decoded messages do not match the declared %d",
			reply, len(messages), messagesCount)
	}
	return messages, nil
}

// optionSpecMinimumSize is the smallest catalog entry: a one-character name
// (a length byte plus at least one byte), kind and flags bytes, and empty
// length-prefixed default and description.
const optionSpecMinimumSize = 2 + 1 + 1 + 4 + 4

// Option flag bits of a DescribeOptions entry. Higher bits are ignored.
const (
	optionFlagUpdatable  = 1 << 0
	optionFlagResettable = 1 << 1
	optionFlagSecret     = 1 << 2
	optionFlagReadOnly   = 1 << 3
	optionFlagCritical   = 1 << 4
)

// DeserializeOptionSpecs reads a DescribeOptions response.
//
// Wire format: [count:u32][ [key_len:u8][key][kind:u8][flags:u8]
// [default_len:u32][default][description_len:u32][description] ]*
func DeserializeOptionSpecs(payload []byte) ([]iggcon.OptionSpec, error) {
	if len(payload) < 4 {
		return nil, fmt.Errorf(
			"not enough data to read option count: need 4 bytes, got %d", len(payload))
	}
	count := binary.LittleEndian.Uint32(payload[0:4])
	position := 4

	specs := make([]iggcon.OptionSpec, 0,
		boundedCapacity(count, len(payload)-position, optionSpecMinimumSize))
	for i := uint32(0); i < count; i++ {
		if len(payload)-position < 1 {
			return nil, fmt.Errorf("truncated option key length at offset %d", position)
		}
		keyLength := int(payload[position])
		position++
		if len(payload)-position < keyLength+2 {
			return nil, fmt.Errorf("truncated option key at offset %d", position)
		}
		key := string(payload[position : position+keyLength])
		position += keyLength

		kind := payload[position]
		flags := payload[position+1]
		position += 2

		defaultValue, read, err := readLengthPrefixed(payload, position, "option default value")
		if err != nil {
			return nil, err
		}
		position += read

		description, read, err := readLengthPrefixed(payload, position, "option description")
		if err != nil {
			return nil, err
		}
		position += read

		specs = append(specs, iggcon.OptionSpec{
			Key:          key,
			DefaultValue: iggcon.HeaderValue{Kind: iggcon.HeaderKind(kind), Value: defaultValue},
			Updatable:    flags&optionFlagUpdatable != 0,
			Resettable:   flags&optionFlagResettable != 0,
			Secret:       flags&optionFlagSecret != 0,
			ReadOnly:     flags&optionFlagReadOnly != 0,
			Critical:     flags&optionFlagCritical != 0,
			Description:  string(description),
		})
	}

	return specs, nil
}

func readLengthPrefixed(payload []byte, position int, field string) ([]byte, int, error) {
	if len(payload)-position < 4 {
		return nil, 0, fmt.Errorf("truncated length prefix for %s at offset %d", field, position)
	}
	length := int(binary.LittleEndian.Uint32(payload[position : position+4]))
	position += 4
	// Where int is 32 bits a wire length above MaxInt32 converts to a negative
	// one, which clears the remaining-bytes check and reaches the slice below
	// with high < low.
	if length < 0 || len(payload)-position < length {
		return nil, 0, fmt.Errorf("truncated %s at offset %d", field, position)
	}
	return payload[position : position+length], 4 + length, nil
}

func DeserializeTopic(payload []byte) (*iggcon.TopicDetails, error) {
	topic, position, err := DeserializeToTopic(payload, 0)
	if err != nil {
		return &iggcon.TopicDetails{}, err
	}

	// The header's count delimits the entries, so a body short of it is
	// refused rather than read as fewer partitions.
	partitions := make([]iggcon.PartitionContract, 0,
		boundedCapacity(topic.PartitionsCount, len(payload)-position, partitionMinimumSize))
	for i := uint32(0); i < topic.PartitionsCount; i++ {
		partition, readBytes, err := DeserializePartition(payload, position)
		if err != nil {
			return nil, err
		}
		partitions = append(partitions, partition)
		position += readBytes
	}
	return &iggcon.TopicDetails{
		Topic:      topic,
		Partitions: partitions,
	}, nil
}

// topicFixedSize covers the fields before the name:
// id + created_at + partitions_count + size_bytes + messages_count + name_len.
// Message expiry, compression and the size cap live in the options blocks.
const topicFixedSize = 4 + 8 + 4 + 8 + 8 + 1 // 33 bytes

// topicMinimumSize is the smallest possible topic element: fixed fields, a
// one-character name (the server rejects an empty one), and the two u32
// options-length prefixes (explicit and derived), both zero.
const topicMinimumSize = topicFixedSize + 1 + 4 + 4

// boundedCapacity caps a wire-declared element count by what the remaining
// bytes could possibly hold.
//
// The count is an unvalidated u32: at max it asks for a multi-hundred-gigabyte
// reservation, and a Go allocation failure cannot be recovered from.
func boundedCapacity(declared uint32, remaining int, minItemSize int) int {
	if remaining <= 0 || minItemSize <= 0 {
		return 0
	}
	capacity := remaining / minItemSize
	if uint64(declared) < uint64(capacity) {
		return int(declared)
	}
	return capacity
}

func DeserializeToTopic(payload []byte, position int) (iggcon.Topic, int, error) {
	remaining := len(payload) - position
	if remaining < topicFixedSize {
		return iggcon.Topic{}, 0, fmt.Errorf(
			"not enough data to read topic header: need %d bytes, got %d",
			topicFixedSize, remaining)
	}

	topic := iggcon.Topic{}
	topic.Id = binary.LittleEndian.Uint32(payload[position : position+4])
	topic.CreatedAt = binary.LittleEndian.Uint64(payload[position+4 : position+12])
	topic.PartitionsCount = binary.LittleEndian.Uint32(payload[position+12 : position+16])
	topic.Size = binary.LittleEndian.Uint64(payload[position+16 : position+24])
	topic.MessagesCount = binary.LittleEndian.Uint64(payload[position+24 : position+32])

	nameLength := int(payload[position+32])
	if remaining < topicFixedSize+nameLength {
		return iggcon.Topic{}, 0, fmt.Errorf(
			"not enough data to read topic name: need %d bytes, got %d",
			topicFixedSize+nameLength, remaining)
	}
	topic.Name = string(payload[position+33 : position+33+nameLength])

	readBytes := topicFixedSize + nameLength
	options, optionsSize, err := deserializeOptions(payload, position+readBytes)
	if err != nil {
		return iggcon.Topic{}, 0, fmt.Errorf("failed to read topic options: %w", err)
	}
	topic.Options = options
	readBytes += optionsSize

	derivedOptions, derivedSize, err := deserializeOptions(payload, position+readBytes)
	if err != nil {
		return iggcon.Topic{}, 0, fmt.Errorf("failed to read topic derived options: %w", err)
	}
	topic.DerivedOptions = derivedOptions
	readBytes += derivedSize

	topic.MessageExpiry = iggcon.Duration(topicUint64Option(topic, iggcon.TopicOptionMessageExpiry, uint64(iggcon.IggyExpiryNeverExpire)))
	topic.MaxTopicSize = topicUint64Option(topic, iggcon.TopicOptionMaxTopicSize, math.MaxUint64)
	topic.SegmentMaxAge = iggcon.Duration(topicUint64Option(topic, iggcon.TopicOptionSegmentMaxAge, uint64(iggcon.IggyExpiryNeverExpire)))
	topic.LocalRetentionAge = iggcon.Duration(topicUint64Option(topic, iggcon.TopicOptionLocalRetentionAge, defaultLocalRetentionAge))
	topic.LocalRetentionSize = topicUint64Option(topic, iggcon.TopicOptionLocalRetentionSize, math.MaxUint64)
	topic.ReadCacheSize = topicOptionalUint64Option(topic, iggcon.TopicOptionReadCacheSize)
	topic.ReadAhead = topicOptionalUint64Option(topic, iggcon.TopicOptionReadAhead)
	if value, ok := topicOption(topic, iggcon.TopicOptionTieredStorage); ok && value.Kind == iggcon.Bool && len(value.Value) == 1 {
		topic.TieredStorage = value.Value[0] != 0
	}
	topic.CompressionAlgorithm = uint8(iggcon.CompressionAlgorithmNone)
	if value, ok := topicOption(topic, iggcon.TopicOptionCompressionAlgorithm); ok && value.Kind == iggcon.String {
		if algorithm, known := compressionAlgorithms[string(value.Value)]; known {
			topic.CompressionAlgorithm = uint8(algorithm)
		}
	}
	topic.TopicType = iggcon.TopicTypeNormal
	if topicStringOption(topic, iggcon.TopicOptionTopicType) == string(iggcon.TopicTypeGeo) {
		topic.TopicType = iggcon.TopicTypeGeo
	}
	// The server refuses a mode and the durations on a normal topic, so stored
	// ones are ignored rather than trusted.
	if topic.TopicType == iggcon.TopicTypeGeo {
		mode := iggcon.GeoModeGeo
		if topicStringOption(topic, iggcon.TopicOptionGeoMode) == string(iggcon.GeoModeGeoTiered) {
			mode = iggcon.GeoModeGeoTiered
		}
		topic.GeoMode = &mode
		topic.FreshUploadInterval = topicDurationOption(topic, iggcon.TopicOptionFreshUploadInterval)
		topic.ConsumerOffsetUploadInterval = topicDurationOption(topic, iggcon.TopicOptionConsumerOffsetUploadInterval)
		topic.PositionsPublishInterval = topicDurationOption(topic, iggcon.TopicOptionPositionsPublishInterval)
		topic.TombstoneGrace = topicDurationOption(topic, iggcon.TopicOptionTombstoneGrace)
		topic.PositionsResumeTimeout = topicDurationOption(topic, iggcon.TopicOptionPositionsResumeTimeout)
		topic.LongTermRewriteMaxInterval = topicDurationOption(topic, iggcon.TopicOptionLongTermRewriteMaxInterval)
	}

	return topic, readBytes, nil
}

// defaultLocalRetentionAge is the catalog default of local_retention_age, one
// day in microseconds.
const defaultLocalRetentionAge uint64 = 86_400_000_000

// compressionAlgorithms maps the catalog spelling of compression_algorithm to
// its code.
var compressionAlgorithms = map[string]iggcon.CompressionAlgorithm{
	"none": iggcon.CompressionAlgorithmNone,
	"gzip": iggcon.CompressionAlgorithmGzip,
}

// topicOption looks a key up in both blocks: a key is explicit or derived,
// never both.
func topicOption(topic iggcon.Topic, key iggcon.TopicOptionKey) (iggcon.HeaderValue, bool) {
	if value, ok := topic.Options[string(key)]; ok {
		return value, true
	}
	value, ok := topic.DerivedOptions[string(key)]
	return value, ok
}

// topicStringOption reads a String option, empty when the server reported
// none.
func topicStringOption(topic iggcon.Topic, key iggcon.TopicOptionKey) string {
	value, ok := topicOption(topic, key)
	if !ok || value.Kind != iggcon.String {
		return ""
	}
	return string(value.Value)
}

// topicUint64Option reads a Uint64 option, or the catalog default when the
// server reported none.
func topicUint64Option(topic iggcon.Topic, key iggcon.TopicOptionKey, fallback uint64) uint64 {
	value, ok := topicOption(topic, key)
	if !ok || value.Kind != iggcon.Uint64 || len(value.Value) != 8 {
		return fallback
	}
	return binary.LittleEndian.Uint64(value.Value)
}

// topicDurationOption reads a Uint64 duration that has no default, nil when
// the server reported none.
func topicDurationOption(topic iggcon.Topic, key iggcon.TopicOptionKey) *iggcon.Duration {
	value := topicOptionalUint64Option(topic, key)
	if value == nil {
		return nil
	}
	duration := iggcon.Duration(*value)
	return &duration
}

// topicOptionalUint64Option reads a Uint64 option that has no default, nil
// when the server reported none.
func topicOptionalUint64Option(topic iggcon.Topic, key iggcon.TopicOptionKey) *uint64 {
	value, ok := topicOption(topic, key)
	if !ok || value.Kind != iggcon.Uint64 || len(value.Value) != 8 {
		return nil
	}
	number := binary.LittleEndian.Uint64(value.Value)
	return &number
}

// partitionCountersSize covers id + created_at + segments_count +
// current_offset + size_bytes + messages_count + context.
const partitionCountersSize = 4 + 8 + 4 + 8 + 8 + 8 + iggcon.PartitionContextSize // 64 bytes

// partitionMinimumSize is a partition whose members and in-sync node lists
// are both empty: the counters and one u8 count per list.
const partitionMinimumSize = partitionCountersSize + 1 + 1 // 66 bytes

func DeserializePartition(payload []byte, position int) (iggcon.PartitionContract, int, error) {
	if position < 0 || position > len(payload) || len(payload)-position < partitionMinimumSize {
		return iggcon.PartitionContract{}, 0, fmt.Errorf("truncated partition response")
	}
	var partitionContext iggcon.PartitionContext
	if err := partitionContext.UnmarshalBinary(payload[position+40 : position+partitionCountersSize]); err != nil {
		return iggcon.PartitionContract{}, 0, err
	}
	id := binary.LittleEndian.Uint32(payload[position : position+4])
	createdAt := binary.LittleEndian.Uint64(payload[position+4 : position+12])
	segmentsCount := binary.LittleEndian.Uint32(payload[position+12 : position+16])
	currentOffset := binary.LittleEndian.Uint64(payload[position+16 : position+24])
	sizeBytes := binary.LittleEndian.Uint64(payload[position+24 : position+32])
	messagesCount := binary.LittleEndian.Uint64(payload[position+32 : position+40])
	members, membersEnd, err := deserializeNodeIds(payload, position+partitionCountersSize, "partition members")
	if err != nil {
		return iggcon.PartitionContract{}, 0, err
	}
	inSyncMembers, end, err := deserializeNodeIds(payload, membersEnd, "partition in-sync members")
	if err != nil {
		return iggcon.PartitionContract{}, 0, err
	}

	partition := iggcon.PartitionContract{
		Context:       partitionContext,
		Id:            id,
		CreatedAt:     createdAt,
		SegmentsCount: segmentsCount,
		CurrentOffset: currentOffset,
		SizeBytes:     sizeBytes,
		MessagesCount: messagesCount,
		Members:       members,
		InSyncMembers: inSyncMembers,
	}

	return partition, end - position, nil
}

// deserializeNodeIds reads a u8 count followed by that many u8 node ids and
// returns the position past the list.
func deserializeNodeIds(payload []byte, position int, field string) ([]uint8, int, error) {
	if position >= len(payload) {
		return nil, 0, fmt.Errorf("truncated %s count at offset %d", field, position)
	}
	count := int(payload[position])
	start := position + 1
	if len(payload)-start < count {
		return nil, 0, fmt.Errorf("truncated %s at offset %d: need %d bytes, got %d",
			field, start, count, len(payload)-start)
	}
	return bytes.Clone(payload[start : start+count]), start + count, nil
}

// consumerGroupFixedSize covers the fields before the name:
// id + partitions_count + members_count + name_len.
const consumerGroupFixedSize = 4 + 4 + 4 + 1

func DeserializeToConsumerGroup(payload []byte, position int) (iggcon.ConsumerGroup, int, error) {
	if position < 0 || position > len(payload) {
		return iggcon.ConsumerGroup{}, 0, truncatedPayloadError("DeserializeToConsumerGroup", 0, len(payload)-position)
	}
	remaining := len(payload) - position
	if remaining < consumerGroupFixedSize {
		return iggcon.ConsumerGroup{}, 0, truncatedPayloadError("DeserializeToConsumerGroup", consumerGroupFixedSize, remaining)
	}
	nameLength := int(payload[position+12])
	readBytes := consumerGroupFixedSize + nameLength
	if remaining < readBytes {
		return iggcon.ConsumerGroup{}, 0, truncatedPayloadError("DeserializeToConsumerGroup", readBytes, remaining)
	}

	return iggcon.ConsumerGroup{
		Id:              binary.LittleEndian.Uint32(payload[position : position+4]),
		PartitionsCount: binary.LittleEndian.Uint32(payload[position+4 : position+8]),
		MembersCount:    binary.LittleEndian.Uint32(payload[position+8 : position+12]),
		Name:            string(payload[position+consumerGroupFixedSize : position+readBytes]),
	}, readBytes, nil
}

func DeserializeConsumerGroup(payload []byte) (*iggcon.ConsumerGroupDetails, error) {
	consumerGroup, pos, err := DeserializeToConsumerGroup(payload, 0)
	if err != nil {
		return nil, err
	}
	members := make([]iggcon.ConsumerGroupMember, 0,
		boundedCapacity(consumerGroup.MembersCount, len(payload)-pos, consumerGroupMemberFixedSize))
	for pos < len(payload) {
		m, readBytes, err := DeserializeToConsumerGroupMember(payload, pos)
		if err != nil {
			return nil, fmt.Errorf("failed to deserialize consumer group member at offset %d: %w", pos, err)
		}
		if readBytes <= 0 {
			return nil, malformedPayloadError("DeserializeConsumerGroup", fmt.Sprintf("invalid readBytes %d at offset %d", readBytes, pos))
		}
		members = append(members, m)
		pos += readBytes
	}
	if uint32(len(members)) != consumerGroup.MembersCount {
		return nil, truncatedPayloadError("DeserializeConsumerGroup", int(consumerGroup.MembersCount), len(members))
	}
	sort.Slice(members, func(i, j int) bool {
		return members[i].ID < members[j].ID
	})
	return &iggcon.ConsumerGroupDetails{
		ConsumerGroup: consumerGroup,
		Members:       members,
	}, nil
}

const consumerGroupMemberFixedSize = 8 // id: u32 (4) + partitions_count: u32 (4)

func DeserializeToConsumerGroupMember(payload []byte, position int) (iggcon.ConsumerGroupMember, int, error) {
	if position < 0 || position > len(payload) {
		return iggcon.ConsumerGroupMember{}, 0, truncatedPayloadError("DeserializeToConsumerGroupMember", 0, len(payload)-position)
	}
	remaining := len(payload) - position
	if remaining < consumerGroupMemberFixedSize {
		return iggcon.ConsumerGroupMember{}, 0, truncatedPayloadError("DeserializeToConsumerGroupMember", consumerGroupMemberFixedSize, remaining)
	}
	id := binary.LittleEndian.Uint32(payload[position : position+4])
	partitionsCount := binary.LittleEndian.Uint32(payload[position+4 : position+8])

	if uint64(partitionsCount) > uint64(remaining-consumerGroupMemberFixedSize)/4 {
		return iggcon.ConsumerGroupMember{}, 0, truncatedPayloadError("DeserializeToConsumerGroupMember",
			consumerGroupMemberFixedSize+int(partitionsCount)*4, remaining)
	}

	partitions := make([]uint32, 0, partitionsCount)
	offset := position + consumerGroupMemberFixedSize
	for i := uint32(0); i < partitionsCount; i++ {
		partitionId := binary.LittleEndian.Uint32(payload[offset : offset+4])
		partitions = append(partitions, partitionId)
		offset += 4
	}
	readBytes := consumerGroupMemberFixedSize + int(partitionsCount)*4
	return iggcon.ConsumerGroupMember{
		ID:              id,
		PartitionsCount: partitionsCount,
		Partitions:      partitions,
	}, readBytes, nil
}

func DeserializeUser(payload []byte) (*iggcon.UserInfoDetails, error) {
	response, position, err := deserializeToUser(payload, 0)
	if err != nil {
		return nil, err
	}
	if position >= len(payload) {
		return nil, truncatedPayloadError("DeserializeUser", position+1, len(payload))
	}
	hasPermissions := payload[position]
	userInfo := iggcon.UserInfo{
		Id:             response.Id,
		CreatedAt:      response.CreatedAt,
		Username:       response.Username,
		Status:         response.Status,
		Options:        response.Options,
		DerivedOptions: response.DerivedOptions,
	}
	if hasPermissions == 1 {
		if len(payload)-(position+1) < 4 {
			return nil, truncatedPayloadError("DeserializeUser", position+5, len(payload))
		}
		permissionLength := binary.LittleEndian.Uint32(payload[position+1 : position+5])
		if uint64(permissionLength) > uint64(len(payload)-(position+5)) {
			return nil, truncatedPayloadError("DeserializeUser", position+5+int(permissionLength), len(payload))
		}
		permissionsPayload := payload[position+5 : position+5+int(permissionLength)]
		permissions, err := deserializePermissions(permissionsPayload)
		if err != nil {
			return nil, fmt.Errorf("failed to deserialize user permissions: %w", err)
		}
		return &iggcon.UserInfoDetails{
			UserInfo:    userInfo,
			Permissions: permissions,
		}, nil
	}
	return &iggcon.UserInfoDetails{
		UserInfo:    userInfo,
		Permissions: nil,
	}, nil
}

const globalPermissionsSize = 10

func deserializePermissions(payload []byte) (*iggcon.Permissions, error) {
	if len(payload) < globalPermissionsSize+1 {
		return nil, truncatedPayloadError("deserializePermissions", globalPermissionsSize+1, len(payload))
	}

	streamMap := make(map[int]*iggcon.StreamPermissions)
	index := 0

	globalPermissions := iggcon.GlobalPermissions{
		ManageServers: payload[index] == 1,
		ReadServers:   payload[index+1] == 1,
		ManageUsers:   payload[index+2] == 1,
		ReadUsers:     payload[index+3] == 1,
		ManageStreams: payload[index+4] == 1,
		ReadStreams:   payload[index+5] == 1,
		ManageTopics:  payload[index+6] == 1,
		ReadTopics:    payload[index+7] == 1,
		PollMessages:  payload[index+8] == 1,
		SendMessages:  payload[index+9] == 1,
	}

	index += globalPermissionsSize

	hasStreams := payload[index]
	if hasStreams == 1 {
		for {
			if len(payload)-(index+1) < 11 {
				return nil, truncatedPayloadError("deserializePermissions (stream)", index+1+11, len(payload))
			}
			index += 1
			streamId := int(binary.LittleEndian.Uint32(payload[index : index+4]))
			index += 4

			manageStream := payload[index] == 1
			readStream := payload[index+1] == 1
			manageTopics := payload[index+2] == 1
			readTopics := payload[index+3] == 1
			pollMessagesStream := payload[index+4] == 1
			sendMessagesStream := payload[index+5] == 1
			topicsMap := make(map[int]*iggcon.TopicPermissions)

			index += 6

			hasTopics := payload[index]
			if hasTopics == 1 {
				for {
					if len(payload)-(index+1) < 9 {
						return nil, truncatedPayloadError("deserializePermissions (topic)", index+1+9, len(payload))
					}
					index += 1
					topicId := int(binary.LittleEndian.Uint32(payload[index : index+4]))
					index += 4

					manageTopic := payload[index] == 1
					readTopic := payload[index+1] == 1
					pollMessagesTopic := payload[index+2] == 1
					sendMessagesTopic := payload[index+3] == 1

					topicsMap[topicId] = &iggcon.TopicPermissions{
						ManageTopic:  manageTopic,
						ReadTopic:    readTopic,
						PollMessages: pollMessagesTopic,
						SendMessages: sendMessagesTopic,
					}

					index += 4

					delimiter := payload[index]
					if delimiter == 0 {
						break
					} else if delimiter != 1 {
						return nil, malformedPayloadError("deserializePermissions", fmt.Sprintf("invalid topic delimiter %d at offset %d", delimiter, index))
					}
				}
			}

			streamMap[streamId] = &iggcon.StreamPermissions{
				ManageStream: manageStream,
				ReadStream:   readStream,
				ManageTopics: manageTopics,
				ReadTopics:   readTopics,
				PollMessages: pollMessagesStream,
				SendMessages: sendMessagesStream,
				Topics:       topicsMap,
			}

			index += 1
			if index >= len(payload) {
				return nil, truncatedPayloadError("deserializePermissions (stream delimiter)", index+1, len(payload))
			}
			streamDelimiter := payload[index]
			if streamDelimiter == 0 {
				break
			} else if streamDelimiter != 1 {
				return nil, malformedPayloadError("deserializePermissions", fmt.Sprintf("invalid stream delimiter %d at offset %d", streamDelimiter, index))
			}
		}
	}

	return &iggcon.Permissions{
		Global:  globalPermissions,
		Streams: streamMap,
	}, nil
}

func deserializeToUser(payload []byte, position int) (*iggcon.UserInfo, int, error) {
	if position < 0 || position > len(payload) || len(payload)-position < 14 {
		return nil, 0, truncatedPayloadError("deserializeToUser", 14, len(payload)-position)
	}

	id := binary.LittleEndian.Uint32(payload[position : position+4])
	createdAt := binary.LittleEndian.Uint64(payload[position+4 : position+12])
	status := payload[position+12]
	var userStatus iggcon.UserStatus
	switch status {
	case 1:
		userStatus = iggcon.Active
	case 2:
		userStatus = iggcon.Inactive
	default:
		return nil, 0, fmt.Errorf("invalid user status: %d", status)
	}

	usernameLength := int(payload[position+13])
	if len(payload)-position < 14+usernameLength {
		return nil, 0, truncatedPayloadError("deserializeToUser username", 14+usernameLength, len(payload)-position)
	}
	username := string(payload[position+14 : position+14+usernameLength])

	readBytes := 14 + usernameLength
	options, optionsSize, err := deserializeOptions(payload, position+readBytes)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to read user options: %w", err)
	}
	readBytes += optionsSize
	derivedOptions, derivedSize, err := deserializeOptions(payload, position+readBytes)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to read user derived options: %w", err)
	}
	readBytes += derivedSize

	return &iggcon.UserInfo{
		Id:             id,
		CreatedAt:      createdAt,
		Status:         userStatus,
		Username:       username,
		Options:        options,
		DerivedOptions: derivedOptions,
	}, readBytes, nil
}

func DeserializeClients(payload []byte) ([]iggcon.ClientInfo, error) {
	if len(payload) == 0 {
		return []iggcon.ClientInfo{}, nil
	}

	length := len(payload)
	position := 0
	// 17 is the minimum bytes for a client info entry.
	response := make([]iggcon.ClientInfo, 0, boundedCapacity(uint32(length/17), length, 17))

	for position < length {
		client, readBytes, err := MapClientInfo(payload, position)
		if err != nil {
			return nil, fmt.Errorf("failed to deserialize client at offset %d: %w", position, err)
		}
		if readBytes <= 0 {
			return nil, malformedPayloadError("DeserializeClients", fmt.Sprintf("invalid readBytes %d at offset %d", readBytes, position))
		}
		response = append(response, client)
		position += readBytes
	}

	return response, nil
}

const clientInfoFixedSize = 4 + 4 + 1 + 4 + 4 // 17 bytes: id(4) + userId(4) + transport(1) + addressLen(4) + consumerGroupsCount(4)

func MapClientInfo(payload []byte, position int) (iggcon.ClientInfo, int, error) {
	if position < 0 || position > len(payload) {
		return iggcon.ClientInfo{}, 0, truncatedPayloadError("MapClientInfo", 0, len(payload)-position)
	}
	remaining := len(payload) - position
	if remaining < clientInfoFixedSize {
		return iggcon.ClientInfo{}, 0, truncatedPayloadError("MapClientInfo", clientInfoFixedSize, remaining)
	}

	id := binary.LittleEndian.Uint32(payload[position : position+4])
	userId := binary.LittleEndian.Uint32(payload[position+4 : position+8])
	transport := "Unknown"

	transportByte := payload[position+8]
	switch transportByte {
	case 1:
		transport = string(iggcon.Tcp)
	case 2:
		transport = string(iggcon.Quic)
	}

	addressLength := int(binary.LittleEndian.Uint32(payload[position+9 : position+13]))
	if addressLength < 0 || addressLength > remaining-clientInfoFixedSize {
		return iggcon.ClientInfo{}, 0, truncatedPayloadError("MapClientInfo address", clientInfoFixedSize+addressLength, remaining)
	}

	address := string(payload[position+13 : position+13+addressLength])
	consumerGroupsCount := binary.LittleEndian.Uint32(payload[position+13+addressLength : position+17+addressLength])
	readBytes := clientInfoFixedSize + addressLength

	return iggcon.ClientInfo{
		ID:                  id,
		UserID:              userId,
		Transport:           transport,
		Address:             address,
		ConsumerGroupsCount: consumerGroupsCount,
	}, readBytes, nil
}

func DeserializeClient(payload []byte) (*iggcon.ClientInfoDetails, error) {
	clientInfo, position, err := MapClientInfo(payload, 0)
	if err != nil {
		return nil, err
	}
	remaining := len(payload) - position
	const consumerGroupEntrySize = 12
	if uint64(clientInfo.ConsumerGroupsCount) > uint64(remaining)/consumerGroupEntrySize {
		return nil, truncatedPayloadError("DeserializeClient",
			position+int(clientInfo.ConsumerGroupsCount)*consumerGroupEntrySize, len(payload))
	}

	consumerGroups := make([]iggcon.ConsumerGroupInfo, 0, clientInfo.ConsumerGroupsCount)
	for i := uint32(0); i < clientInfo.ConsumerGroupsCount; i++ {
		streamId := binary.LittleEndian.Uint32(payload[position : position+4])
		topicId := binary.LittleEndian.Uint32(payload[position+4 : position+8])
		groupId := binary.LittleEndian.Uint32(payload[position+8 : position+12])

		consumerGroup := iggcon.ConsumerGroupInfo{
			StreamId: streamId,
			TopicId:  topicId,
			GroupId:  groupId,
		}
		consumerGroups = append(consumerGroups, consumerGroup)
		position += consumerGroupEntrySize
	}

	if position != len(payload) {
		return nil, malformedPayloadError("DeserializeClient", fmt.Sprintf("%d trailing bytes", len(payload)-position))
	}

	return &iggcon.ClientInfoDetails{
		ClientInfo:     clientInfo,
		ConsumerGroups: consumerGroups,
	}, nil
}

func DeserializeAccessToken(payload []byte) (*iggcon.RawPersonalAccessToken, error) {
	if len(payload) < 1 {
		return nil, truncatedPayloadError("DeserializeAccessToken", 1, len(payload))
	}
	tokenLength := int(payload[0])
	if len(payload)-1 < tokenLength {
		return nil, truncatedPayloadError("DeserializeAccessToken", 1+tokenLength, len(payload))
	}
	token := string(payload[1 : 1+tokenLength])
	return &iggcon.RawPersonalAccessToken{
		Token: token,
	}, nil
}

func DeserializeAccessTokens(payload []byte) ([]iggcon.PersonalAccessTokenInfo, error) {
	if len(payload) == 0 {
		return []iggcon.PersonalAccessTokenInfo{}, nil
	}

	position := 0
	length := len(payload)
	// Minimum PAT entry size is 9 bytes (1 byte name length + 0 byte name + 8 bytes expiry).
	result := make([]iggcon.PersonalAccessTokenInfo, 0, boundedCapacity(uint32(length/9), length, 9))

	for position < length {
		response, readBytes, err := deserializeToPersonalAccessTokenResponse(payload, position)
		if err != nil {
			return nil, fmt.Errorf("failed to deserialize personal access token at offset %d: %w", position, err)
		}
		if readBytes <= 0 {
			return nil, malformedPayloadError("DeserializeAccessTokens", fmt.Sprintf("invalid readBytes %d at offset %d", readBytes, position))
		}
		result = append(result, response)
		position += readBytes
	}

	return result, nil
}

func deserializeToPersonalAccessTokenResponse(payload []byte, position int) (iggcon.PersonalAccessTokenInfo, int, error) {
	if position < 0 || position >= len(payload) {
		return iggcon.PersonalAccessTokenInfo{}, 0, truncatedPayloadError("deserializeToPersonalAccessTokenResponse", position+1, len(payload))
	}
	nameLength := int(payload[position])
	entrySize := 1 + nameLength + 8
	if len(payload)-position < entrySize {
		return iggcon.PersonalAccessTokenInfo{}, 0, truncatedPayloadError("deserializeToPersonalAccessTokenResponse", entrySize, len(payload)-position)
	}
	name := string(payload[position+1 : position+1+nameLength])
	expiryBytes := payload[position+1+nameLength : position+entrySize]
	var expiry *time.Time

	if unixMicroSeconds := binary.LittleEndian.Uint64(expiryBytes); unixMicroSeconds != 0 {
		expiryTime := time.UnixMicro(int64(unixMicroSeconds))
		expiry = &expiryTime
	}

	return iggcon.PersonalAccessTokenInfo{
		Name:   name,
		Expiry: expiry,
	}, entrySize, nil
}

// confirmationEntryLength is the width of one send confirmation:
// [stream_id u32][topic_id u32][partition_id u32][base_offset u64].
const confirmationEntryLength = 20

// DeserializeSendMessagesConfirmations decodes [count u32] followed by count
// confirmation entries. An empty payload is an empty list. Trailing bytes are
// a decode error, because a frame the client cannot account for means the
// stream is out of sync.
func DeserializeSendMessagesConfirmations(payload []byte) (*iggcon.SendMessagesResponse, error) {
	if len(payload) == 0 {
		return &iggcon.SendMessagesResponse{}, nil
	}
	if len(payload) < 4 {
		return nil, fmt.Errorf("send confirmations: %d bytes is short of the count", len(payload))
	}

	count := binary.LittleEndian.Uint32(payload)
	body := payload[4:]
	if uint64(len(body)) != uint64(count)*confirmationEntryLength {
		return nil, fmt.Errorf(
			"send confirmations: %d entries do not fill %d body bytes", count, len(body))
	}

	confirmations := make([]iggcon.SendMessagesConfirmation, 0, count)
	for offset := 0; offset < len(body); offset += confirmationEntryLength {
		entry := body[offset : offset+confirmationEntryLength]
		confirmations = append(confirmations, iggcon.SendMessagesConfirmation{
			StreamId:    binary.LittleEndian.Uint32(entry[0:4]),
			TopicId:     binary.LittleEndian.Uint32(entry[4:8]),
			PartitionId: binary.LittleEndian.Uint32(entry[8:12]),
			BaseOffset:  binary.LittleEndian.Uint64(entry[12:20]),
		})
	}
	return &iggcon.SendMessagesResponse{Confirmations: confirmations}, nil
}

// assignmentHeaderLength covers [generation u64][partitions_count u32].
const assignmentHeaderLength = 12

// DeserializeConsumerGroupAssignment decodes
// [generation u64][partitions_count u32][partition_id u32 x n]. An empty
// payload means the client is not a member of the group, reported as
// ErrConsumerGroupMemberNotFound. A member holding no partition arrives as a
// header with a zero count and decodes to an empty Partitions slice.
func DeserializeConsumerGroupAssignment(payload []byte) (*iggcon.ConsumerGroupAssignment, error) {
	if len(payload) == 0 {
		return nil, ierror.ErrConsumerGroupMemberNotFound
	}
	if len(payload) < assignmentHeaderLength {
		return nil, fmt.Errorf("group assignment: %d bytes is short of the header", len(payload))
	}

	partitions, err := partitionIds("group assignment",
		binary.LittleEndian.Uint32(payload[8:12]), payload[assignmentHeaderLength:])
	if err != nil {
		return nil, err
	}
	return &iggcon.ConsumerGroupAssignment{
		Generation: binary.LittleEndian.Uint64(payload[0:8]),
		Partitions: partitions,
	}, nil
}

// partitionIds decodes the count partition ids that fill body.
func partitionIds(reply string, count uint32, body []byte) ([]uint32, error) {
	if uint64(len(body)) != uint64(count)*4 {
		return nil, fmt.Errorf("%s: %d partitions do not fill %d body bytes", reply, count, len(body))
	}
	partitions := make([]uint32, 0, count)
	for offset := 0; offset < len(body); offset += 4 {
		partitions = append(partitions, binary.LittleEndian.Uint32(body[offset:offset+4]))
	}
	return partitions, nil
}
