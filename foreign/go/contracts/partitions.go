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
	"encoding/binary"
	"errors"
	"fmt"

	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/google/uuid"
)

const PartitionContextSize = 24

const PartitionRouteSize = 25
const PartitionEpochRouteSize = 33

type PartitionRoute struct {
	ConfigurationEpoch uint64
	Incarnation        uint64
	MetadataOp         uint64
	View               uint32
	PartitionsCount    uint32
	PrimaryReplica     uint8
}

func (r *PartitionRoute) UnmarshalBinary(data []byte) error {
	if len(data) != PartitionRouteSize {
		return errors.New("invalid partition route size")
	}
	r.ConfigurationEpoch = 0
	r.Incarnation = binary.LittleEndian.Uint64(data)
	r.MetadataOp = binary.LittleEndian.Uint64(data[8:])
	r.View = binary.LittleEndian.Uint32(data[16:])
	r.PartitionsCount = binary.LittleEndian.Uint32(data[20:])
	r.PrimaryReplica = data[24]
	return nil
}

func (r *PartitionRoute) UnmarshalEpochBinary(data []byte) error {
	if len(data) != PartitionEpochRouteSize {
		return errors.New("invalid partition epoch route size")
	}
	r.Incarnation = binary.LittleEndian.Uint64(data)
	r.ConfigurationEpoch = binary.LittleEndian.Uint64(data[8:])
	r.MetadataOp = binary.LittleEndian.Uint64(data[16:])
	r.View = binary.LittleEndian.Uint32(data[24:])
	r.PartitionsCount = binary.LittleEndian.Uint32(data[28:])
	r.PrimaryReplica = data[32]
	return nil
}

func (r PartitionRoute) Context() PartitionContext {
	return PartitionContext{Incarnation: r.Incarnation, MetadataOp: r.MetadataOp}
}

type PartitionContext struct {
	Incarnation     uint64 `json:"incarnation"`
	OwnerGeneration uint64 `json:"ownerGeneration"`
	MetadataOp      uint64 `json:"metadataOp"`
}

func (c *PartitionContext) UnmarshalBinary(data []byte) error {
	if len(data) != PartitionContextSize {
		return errors.New("invalid partition context size")
	}
	c.Incarnation = binary.LittleEndian.Uint64(data)
	c.OwnerGeneration = binary.LittleEndian.Uint64(data[8:])
	c.MetadataOp = binary.LittleEndian.Uint64(data[16:])
	return nil
}

type PartitionContract struct {
	Context       PartitionContext `json:"context"`
	Id            uint32           `json:"id"`
	MessagesCount uint64           `json:"messagesCount"`
	CreatedAt     uint64           `json:"createdAt"`
	SegmentsCount uint32           `json:"segmentsCount"`
	CurrentOffset uint64           `json:"currentOffset"`
	SizeBytes     uint64           `json:"sizeBytes"`
	// Members are the node ids that store the partition, in member order.
	Members []uint8 `json:"members"`
	// InSyncMembers are the members the partition's primary last reported in
	// sync and that are up. Empty until the primary first reports.
	InSyncMembers []uint8 `json:"inSyncMembers"`
}

type PartitioningKind int

const (
	Balanced        PartitioningKind = 1
	PartitionIdKind PartitioningKind = 2
	MessageKey      PartitioningKind = 3
	// CustomKind is resolved on the client by the partitioner that the client
	// was created with, and never sent. It lies outside the kinds of the
	// server, so it cannot collide with a future one.
	CustomKind PartitioningKind = -1
)

// PartitionerFunc picks one partition for a whole batch of SendMessages sent
// with Custom partitioning.
// messages holds at least one message. partitionsCount is never 0, and the
// result must be in [0, partitionsCount); any other result fails the send with
// ErrInvalidCommand. The count is the one that the client cached for the topic,
// and it can be stale. The client reads it again, for example, after its own
// change to streams or topics, on a new session, or when the server reports
// that the partition does not exist, so partitions that another client adds
// can stay unseen for a while.
//
// The client can call the function from every goroutine that shares it, and
// twice for one send: after the server reports that the partition does not
// exist, it reads the count again and calls the function once more. So it must
// be safe for concurrent use, and it must not modify messages. The encoder can
// set a zero message id between the two calls. An error from the function
// fails the send and is returned as is.
//
// With an encryptor, as with the Rust producer, the client calls the function
// after it encrypts the batch: the function receives encrypted payloads and
// user headers, and the same content encrypts differently each time. Route on
// Header.Id only when you set it with WithID, because the client gives a
// random id to a message whose id is zero, or route on values known outside
// the messages.
type PartitionerFunc func(
	streamId, topicId Identifier,
	messages []IggyMessage,
	partitionsCount uint32,
) (uint32, error)

type Partitioning struct {
	Kind   PartitioningKind
	Length int
	Value  []byte
}

func None() Partitioning {
	return Partitioning{
		Kind:   Balanced,
		Length: 0,
		Value:  make([]byte, 0),
	}
}

// Custom sends each batch to the partition that the partitioner of the
// client picks, which client.WithPartitioner or tcp.WithPartitioner sets. A
// client without one refuses the send with ierror.ErrInvalidCommand. To route
// messages of one batch to different partitions, split the batch and send
// each part on its own.
func Custom() Partitioning {
	return Partitioning{
		Kind:   CustomKind,
		Length: 0,
		Value:  make([]byte, 0),
	}
}

func PartitionId(value uint32) Partitioning {
	bytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(bytes, value)

	return Partitioning{
		Kind:   PartitionIdKind,
		Length: 4,
		Value:  bytes,
	}
}

func EntityIdString(value string) (Partitioning, error) {
	if len(value) == 0 || len(value) > 255 {
		return Partitioning{}, errors.New("value has incorrect size, must be between 1 and 255")
	}

	return Partitioning{
		Kind:   MessageKey,
		Length: len(value),
		Value:  []byte(value),
	}, nil
}

func EntityIdBytes(value []byte) (Partitioning, error) {
	if len(value) == 0 || len(value) > 255 {
		return Partitioning{}, errors.New("value has incorrect size, must be between 1 and 255")
	}

	return Partitioning{
		Kind:   MessageKey,
		Length: len(value),
		Value:  value,
	}, nil
}

func EntityIdInt(value int) Partitioning {
	bytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(bytes, uint32(value))
	return Partitioning{
		Kind:   MessageKey,
		Length: 4,
		Value:  bytes,
	}
}

func EntityIdUlong(value uint64) Partitioning {
	bytes := make([]byte, 8)
	binary.LittleEndian.PutUint64(bytes, value)
	return Partitioning{
		Kind:   MessageKey,
		Length: 8,
		Value:  bytes,
	}
}

func EntityIdGuid(value uuid.UUID) Partitioning {
	bytes := value[:]
	return Partitioning{
		Kind:   MessageKey,
		Length: len(bytes),
		Value:  bytes,
	}
}

func (p Partitioning) MarshalBinary() ([]byte, error) {
	return p.AppendBinary(make([]byte, 0, 2+p.Length))
}

func (p Partitioning) AppendBinary(b []byte) ([]byte, error) {
	if p.Kind == CustomKind {
		return b, fmt.Errorf("%w: a custom partitioning is resolved by the client and has no encoding",
			ierror.ErrInvalidCommand)
	}
	b = append(b, byte(p.Kind), byte(p.Length))
	return append(b, p.Value...), nil
}
