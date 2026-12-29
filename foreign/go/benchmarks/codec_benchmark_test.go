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

package benchmarks

import (
	"encoding/binary"
	"fmt"
	"testing"

	binaryserialization "github.com/apache/iggy/foreign/go/binary_serialization"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	"github.com/apache/iggy/foreign/go/internal/command"
)

func makeBatchMessages(count, payloadSize int) []iggcon.IggyMessage {
	payload := make([]byte, payloadSize)
	for i := range payload {
		payload[i] = byte(i)
	}
	messages := make([]iggcon.IggyMessage, count)
	for i := range messages {
		messages[i] = iggcon.IggyMessage{
			Header: iggcon.MessageHeader{
				OriginTimestamp: 1_700_000_000_000_000 + uint64(i),
			},
			Payload: payload,
		}
	}
	return messages
}

func BenchmarkSendMessagesEncode(b *testing.B) {
	streamId, _ := iggcon.NewIdentifier(uint32(1))
	topicId, _ := iggcon.NewIdentifier(uint32(2))
	partitioning := iggcon.PartitionId(0)

	cases := []struct {
		name        string
		count       int
		payloadSize int
		freshIDs    bool
	}{
		{"1000x100B_freshID", 1000, 100, true},
		{"100x1000B_freshID", 100, 1000, true},
		{"1000x1000B_freshID", 1000, 1000, true},
		{"1000x1000B_presetID", 1000, 1000, false},
		{"16x64KiB_freshID", 16, 65536, true},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			messages := makeBatchMessages(tc.count, tc.payloadSize)
			if !tc.freshIDs {
				for i := range messages {
					command.AssignMessageID(&messages[i].Header.Id)
				}
			}
			req := &command.SendMessages{
				StreamId:     streamId,
				TopicId:      topicId,
				Partitioning: partitioning,
				Messages:     messages,
			}
			buf := make([]byte, 0, 4*1024*1024)
			b.SetBytes(int64(tc.count * tc.payloadSize))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if tc.freshIDs {
					for i := range messages {
						messages[i].Header.Id = iggcon.MessageID{}
					}
				}
				out, err := req.AppendBinaryWithin(buf[:256], 4*1024*1024)
				if err != nil {
					b.Fatal(err)
				}
				buf = out
				benchSink = out
			}
		})
	}
}

func BenchmarkFetchSectionDecode(b *testing.B) {
	streamId, _ := iggcon.NewIdentifier(uint32(1))
	topicId, _ := iggcon.NewIdentifier(uint32(2))
	partitioning := iggcon.PartitionId(0)

	cases := []struct {
		count       int
		payloadSize int
	}{
		{1000, 100},
		{100, 1000},
		{1000, 1000},
		{16, 65536},
	}

	for _, tc := range cases {
		name := fmt.Sprintf("%dx%dB", tc.count, tc.payloadSize)
		b.Run(name, func(b *testing.B) {
			messages := makeBatchMessages(tc.count, tc.payloadSize)
			req := &command.SendMessages{
				StreamId:     streamId,
				TopicId:      topicId,
				Partitioning: partitioning,
				Messages:     messages,
			}
			encoded, err := req.MarshalBinary()
			if err != nil {
				b.Fatal(err)
			}
			metaLen := binary.LittleEndian.Uint32(encoded[:4])
			records := encoded[4+metaLen:]
			section := iggcon.FetchMessagesSection{
				PartitionId:   0,
				CurrentOffset: uint64(tc.count - 1),
				MessageCount:  uint32(tc.count),
				NextOffset:    uint64(tc.count),
				Records:       records,
			}
			b.SetBytes(int64(tc.count * tc.payloadSize))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				polled, err := binaryserialization.DeserializeSectionMessages(section)
				if err != nil {
					b.Fatal(err)
				}
				if len(polled.Messages) != tc.count {
					b.Fatalf("got %d messages, want %d", len(polled.Messages), tc.count)
				}
			}
		})
	}
}
