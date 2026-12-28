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

	iggcon "github.com/apache/iggy/foreign/go/contracts"
)

// ackQuorum is the AckLevel the offset commands send: the server replies only
// once the write is committed.
const ackQuorum byte = 1

type StoreConsumerOffsetRequest struct {
	StreamId    iggcon.Identifier `json:"streamId"`
	TopicId     iggcon.Identifier `json:"topicId"`
	Consumer    iggcon.Consumer   `json:"consumer"`
	PartitionId *uint32           `json:"partitionId"`
	Offset      uint64            `json:"offset"`
}

func (s *StoreConsumerOffsetRequest) Code() Code {
	return StoreOffsetCode
}

func (s *StoreConsumerOffsetRequest) AppendBinary(b []byte) ([]byte, error) {
	b, err := appendPollTarget(b, s.Consumer, s.StreamId, s.TopicId)
	if err != nil {
		return nil, err
	}
	if s.PartitionId != nil {
		b = append(b, 1)
		b = binary.LittleEndian.AppendUint32(b, *s.PartitionId)
	} else {
		b = append(b, 0, 0, 0, 0, 0)
	}
	b = binary.LittleEndian.AppendUint64(b, s.Offset)
	return append(b, ackQuorum), nil
}

func (s *StoreConsumerOffsetRequest) MarshalBinary() ([]byte, error) {
	return s.AppendBinary(nil)
}

type GetConsumerOffset struct {
	StreamId    iggcon.Identifier `json:"streamId"`
	TopicId     iggcon.Identifier `json:"topicId"`
	Consumer    iggcon.Consumer   `json:"consumer"`
	PartitionId *uint32           `json:"partitionId"`
}

func (g *GetConsumerOffset) Code() Code {
	return GetOffsetCode
}

func (g *GetConsumerOffset) AppendBinary(b []byte) ([]byte, error) {
	b, err := appendPollTarget(b, g.Consumer, g.StreamId, g.TopicId)
	if err != nil {
		return nil, err
	}
	if g.PartitionId != nil {
		b = append(b, 1)
		b = binary.LittleEndian.AppendUint32(b, *g.PartitionId)
	} else {
		b = append(b, 0, 0, 0, 0, 0)
	}
	return b, nil
}

func (g *GetConsumerOffset) MarshalBinary() ([]byte, error) {
	return g.AppendBinary(nil)
}

type DeleteConsumerOffset struct {
	Consumer    iggcon.Consumer
	StreamId    iggcon.Identifier
	TopicId     iggcon.Identifier
	PartitionId *uint32
}

func (d *DeleteConsumerOffset) Code() Code {
	return DeleteConsumerOffsetCode
}

func (d *DeleteConsumerOffset) AppendBinary(b []byte) ([]byte, error) {
	b, err := appendPollTarget(b, d.Consumer, d.StreamId, d.TopicId)
	if err != nil {
		return nil, err
	}
	if d.PartitionId != nil {
		b = append(b, 1)
		b = binary.LittleEndian.AppendUint32(b, *d.PartitionId)
	} else {
		b = append(b, 0, 0, 0, 0, 0)
	}
	return append(b, ackQuorum), nil
}

func (d *DeleteConsumerOffset) MarshalBinary() ([]byte, error) {
	return d.AppendBinary(nil)
}
