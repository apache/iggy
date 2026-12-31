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
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"unicode/utf8"

	ierror "github.com/apache/iggy/foreign/go/errors"
)

// ClusterRequestID identifies one logical mutation across sessions. The zero value is invalid.
type ClusterRequestID Unsigned128

func NewClusterRequestID() ClusterRequestID {
	var bytes [16]byte
	for {
		rand.Read(bytes[:])
		id := readUnsigned128(bytes[:])
		if !id.IsZero() {
			return ClusterRequestID(id)
		}
	}
}

func ParseClusterRequestID(text string) (ClusterRequestID, error) {
	var bytes [16]byte
	if len(text) != 32 {
		return ClusterRequestID{}, ierror.ErrInvalidFormat
	}
	if _, err := hex.Decode(bytes[:], []byte(text)); err != nil {
		return ClusterRequestID{}, ierror.ErrInvalidFormat
	}
	id := ClusterRequestID{High: binary.BigEndian.Uint64(bytes[:]), Low: binary.BigEndian.Uint64(bytes[8:])}
	if id == (ClusterRequestID{}) {
		return ClusterRequestID{}, ierror.ErrInvalidCommand
	}
	return id, nil
}

func (id ClusterRequestID) String() string { return Unsigned128(id).String() }

// ClusterOperationSelector selects an operation by ID or request ID. The zero value selects the active operation.
type ClusterOperationSelector struct {
	OperationID *uint64
	RequestID   *ClusterRequestID
}

func (selector ClusterOperationSelector) MarshalBinary() ([]byte, error) {
	switch {
	case selector.OperationID != nil && selector.RequestID != nil:
		return nil, ierror.ErrInvalidCommand
	case selector.OperationID != nil:
		return binary.LittleEndian.AppendUint64([]byte{1}, *selector.OperationID), nil
	case selector.RequestID != nil:
		if *selector.RequestID == (ClusterRequestID{}) {
			return nil, ierror.ErrInvalidCommand
		}
		return appendUnsigned128([]byte{2}, Unsigned128(*selector.RequestID)), nil
	default:
		return []byte{0}, nil
	}
}

// ClusterNodeEndpoint lists the node address and transport ports advertised to the cluster.
type ClusterNodeEndpoint struct {
	Name      string
	IP        string
	TCP       uint16
	QUIC      uint16
	HTTP      uint16
	WebSocket uint16
	Replica   uint16
}

// ClusterMutation reports the accepted operation and whether the request was a replay.
type ClusterMutation struct {
	OperationID uint64
	Revision    uint64
	NodeID      uint8
	Existing    bool
}

// AdmitClusterNode reserves a learner slot for a joining node.
type AdmitClusterNode struct {
	RequestID        ClusterRequestID
	ExpectedRevision uint64
	RequestedSlot    *uint8
	Endpoint         ClusterNodeEndpoint
	Rack             *string
	GrantVerifier    JoinGrantVerifier
	// ExpiresAt is the admission deadline in microseconds since the Unix epoch.
	ExpiresAt uint64
}

func (request AdmitClusterNode) MarshalBinary() ([]byte, error) {
	body, err := clusterHeader(request.RequestID, request.ExpectedRevision, 1)
	if err != nil {
		return nil, err
	}
	slot := uint8(255)
	if request.RequestedSlot != nil {
		slot = *request.RequestedSlot
		if slot >= 32 {
			return nil, ierror.ErrInvalidCommand
		}
	}
	body = append(body, slot)
	endpoint := request.Endpoint
	for _, name := range []string{endpoint.Name, endpoint.IP} {
		if !validClusterName(name) {
			return nil, ierror.ErrInvalidFormat
		}
		body = append(body, byte(len(name)))
		body = append(body, name...)
	}
	for _, port := range [...]uint16{endpoint.TCP, endpoint.QUIC, endpoint.HTTP, endpoint.WebSocket, endpoint.Replica} {
		body = binary.LittleEndian.AppendUint16(body, port)
	}
	if request.Rack == nil {
		body = append(body, 0)
	} else {
		if !validClusterName(*request.Rack) {
			return nil, ierror.ErrInvalidFormat
		}
		body = append(body, byte(len(*request.Rack)))
		body = append(body, *request.Rack...)
	}
	body = append(body, request.GrantVerifier[:]...)
	return binary.LittleEndian.AppendUint64(body, request.ExpiresAt), nil
}

// CancelClusterOperation requests cancellation of an operation that still allows it.
type CancelClusterOperation struct {
	RequestID        ClusterRequestID
	ExpectedRevision uint64
	OperationID      uint64
}

func (request CancelClusterOperation) MarshalBinary() ([]byte, error) {
	body, err := clusterHeader(request.RequestID, request.ExpectedRevision, 2)
	if err != nil {
		return nil, err
	}
	return binary.LittleEndian.AppendUint64(body, request.OperationID), nil
}

// MoveClusterPartition moves a partition to the specified replicas and primary.
type MoveClusterPartition struct {
	RequestID        ClusterRequestID
	ExpectedRevision uint64
	StreamID         uint32
	TopicID          uint32
	PartitionID      uint32
	TargetNodes      []uint8
	PrimaryNode      uint8
}

func (request MoveClusterPartition) MarshalBinary() ([]byte, error) {
	body, err := clusterHeader(request.RequestID, request.ExpectedRevision, 3)
	if err != nil {
		return nil, err
	}
	body = binary.LittleEndian.AppendUint32(body, request.StreamID)
	body = binary.LittleEndian.AppendUint32(body, request.TopicID)
	body = binary.LittleEndian.AppendUint32(body, request.PartitionID)
	return appendOrderedNodes(body, request.TargetNodes, request.PrimaryNode)
}

// EvacuateClusterNode moves copies off a node before removing it.
type EvacuateClusterNode struct {
	RequestID        ClusterRequestID
	ExpectedRevision uint64
	NodeID           uint8
}

func (request EvacuateClusterNode) MarshalBinary() ([]byte, error) {
	body, err := clusterHeader(request.RequestID, request.ExpectedRevision, 8)
	if err != nil {
		return nil, err
	}
	return appendClusterNodes(body, request.NodeID)
}

// RedistributeClusterNodes balances partition copies across the selected nodes.
type RedistributeClusterNodes struct {
	RequestID        ClusterRequestID
	ExpectedRevision uint64
	NodeIDs          []uint8
}

func (request RedistributeClusterNodes) MarshalBinary() ([]byte, error) {
	body, err := clusterHeader(request.RequestID, request.ExpectedRevision, 9)
	if err != nil {
		return nil, err
	}
	return appendClusterNodes(append(body, byte(len(request.NodeIDs))), request.NodeIDs...)
}

// ReplaceClusterNode moves a node's copies to a spare before removal.
type ReplaceClusterNode struct {
	RequestID        ClusterRequestID
	ExpectedRevision uint64
	NodeID           uint8
	SpareNodeID      uint8
}

func (request ReplaceClusterNode) MarshalBinary() ([]byte, error) {
	body, err := clusterHeader(request.RequestID, request.ExpectedRevision, 10)
	if err != nil {
		return nil, err
	}
	return appendClusterNodes(body, request.NodeID, request.SpareNodeID)
}

// MaintainClusterNode opens a maintenance window so the caller can assess whether the node may stop.
type MaintainClusterNode struct {
	RequestID        ClusterRequestID
	ExpectedRevision uint64
	NodeID           uint8
}

func (request MaintainClusterNode) MarshalBinary() ([]byte, error) {
	body, err := clusterHeader(request.RequestID, request.ExpectedRevision, 11)
	if err != nil {
		return nil, err
	}
	return appendClusterNodes(body, request.NodeID)
}

// PromoteMetadataVoters adds bound learners to the metadata voter set.
type PromoteMetadataVoters struct {
	RequestID        ClusterRequestID
	ExpectedRevision uint64
	Nodes            []uint8
	PrimaryNode      uint8
}

func (request PromoteMetadataVoters) MarshalBinary() ([]byte, error) {
	body, err := clusterHeader(request.RequestID, request.ExpectedRevision, 16)
	if err != nil {
		return nil, err
	}
	return appendOrderedNodes(body, request.Nodes, request.PrimaryNode)
}

// RemoveMetadataVoter removes a node from the metadata voter set.
type RemoveMetadataVoter struct {
	RequestID        ClusterRequestID
	ExpectedRevision uint64
	Node             uint8
	PrimaryNode      uint8
}

func (request RemoveMetadataVoter) MarshalBinary() ([]byte, error) {
	body, err := clusterHeader(request.RequestID, request.ExpectedRevision, 17)
	if err != nil {
		return nil, err
	}
	return appendClusterNodes(body, request.Node, request.PrimaryNode)
}

// ActivateRelease requests activation of a new release level.
type ActivateRelease struct {
	RequestID        ClusterRequestID
	ExpectedRevision uint64
	SourceLevel      uint32
	TargetLevel      uint32
}

func (request ActivateRelease) MarshalBinary() ([]byte, error) {
	body, err := clusterHeader(request.RequestID, request.ExpectedRevision, 18)
	if err != nil {
		return nil, err
	}
	body = binary.LittleEndian.AppendUint32(body, request.SourceLevel)
	return binary.LittleEndian.AppendUint32(body, request.TargetLevel), nil
}

func clusterHeader(id ClusterRequestID, revision uint64, action uint8) ([]byte, error) {
	if id == (ClusterRequestID{}) {
		return nil, ierror.ErrInvalidCommand
	}
	body := appendUnsigned128(make([]byte, 0, 64), Unsigned128(id))
	body = binary.LittleEndian.AppendUint64(body, revision)
	return append(body, action), nil
}

func appendOrderedNodes(body []byte, nodes []uint8, primary uint8) ([]byte, error) {
	body, err := appendClusterNodes(append(body, byte(len(nodes))), nodes...)
	if err != nil {
		return nil, err
	}
	return appendClusterNodes(body, primary)
}

func appendClusterNodes(body []byte, nodes ...uint8) ([]byte, error) {
	if len(nodes) == 0 || len(nodes) > 32 {
		return nil, ierror.ErrInvalidCommand
	}
	for _, node := range nodes {
		if node >= 32 {
			return nil, ierror.ErrInvalidCommand
		}
	}
	return append(body, nodes...), nil
}

func validClusterName(name string) bool {
	return len(name) > 0 && len(name) <= 255 && utf8.ValidString(name)
}
