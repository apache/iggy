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

package tcp

import (
	"context"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// consumerGroupBody builds one wire consumer group:
// [id u32][partitions u32][members u32][name_length u8][name].
func consumerGroupBody(id, partitions, members uint32, name string) []byte {
	body := binary.LittleEndian.AppendUint32(nil, id)
	body = binary.LittleEndian.AppendUint32(body, partitions)
	body = binary.LittleEndian.AppendUint32(body, members)
	body = append(body, byte(len(name)))
	return append(body, name...)
}

func TestGetConsumerGroups_DecodesTheRoster(t *testing.T) {
	client, serverConn := newPipeClient(t)
	body := pageBody(nil,
		consumerGroupBody(1, 3, 2, "billing"),
		consumerGroupBody(2, 1, 0, "audit"))
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, body)
	})

	groups, err := client.GetConsumerGroups(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 2))
	require.NoError(t, err)
	require.Len(t, groups, 2)
	assert.Equal(t, "billing", groups[0].Name)
	assert.Equal(t, uint32(3), groups[0].PartitionsCount)
	assert.Equal(t, "audit", groups[1].Name)
}

// The server answers a missing group with an empty reply, and the Rust SDK
// returns None for it.
func TestGetConsumerGroup_ReturnsNoGroupAndNoErrorForAMissingGroup(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, nil)
	})

	group, err := client.GetConsumerGroup(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 2), numericIdentifier(t, 3))
	require.NoError(t, err)
	assert.Nil(t, group)
}

func TestCreateConsumerGroup_RejectsAnInvalidNameWithoutWriting(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationCreateConsumerGroup, resultSection())
	})

	for _, name := range []string{"", strings.Repeat("x", MaxStringLength+1)} {
		_, err := client.CreateConsumerGroup(context.Background(),
			numericIdentifier(t, 1), numericIdentifier(t, 2), name)
		assert.ErrorIs(t, err, ierror.ErrInvalidConsumerGroupName, "name %q", name)
	}
	assert.Empty(t, server.recorded(), "an invalid name never reaches the wire")
}

func TestCreateConsumerGroup_DecodesTheCreatedGroup(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationCreateConsumerGroup,
			append(resultSection(), consumerGroupBody(7, 3, 0, "billing")...))
	})

	group, err := client.CreateConsumerGroup(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 2), "billing")
	require.NoError(t, err)
	assert.Equal(t, uint32(7), group.Id)
	assert.Equal(t, "billing", group.Name)
}

func TestDeleteConsumerGroup_MarksTheGroupAsLeft(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationDeleteConsumerGroup, resultSection())
	})

	streamId := numericIdentifier(t, 1)
	topicId := numericIdentifier(t, 2)
	groupId := numericIdentifier(t, 3)
	require.NoError(t, client.DeleteConsumerGroup(
		context.Background(), streamId, topicId, groupId))

	assert.True(t, client.groups.hasLeft(newGroupKey(streamId, topicId, groupId)),
		"a poll after the delete must not recreate the membership")
}

func TestSyncConsumerGroup_ReportsANonMemberAsATypedError(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, nil)
	})

	assignment, err := client.SyncConsumerGroup(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 2), numericIdentifier(t, 3))
	assert.ErrorIs(t, err, ierror.ErrConsumerGroupMemberNotFound)
	assert.Nil(t, assignment)
}

func TestSyncConsumerGroup_KeepsAMemberWithoutPartitionsNonNil(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, assignmentBody(6))
	})

	assignment, err := client.SyncConsumerGroup(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 2), numericIdentifier(t, 3))
	require.NoError(t, err)
	require.NotNil(t, assignment, "membership and emptiness are different states")
	assert.Equal(t, uint64(6), assignment.Generation)
	assert.Empty(t, assignment.Partitions)
}

// A sync that changes the assignment raises the metadata watermark to the
// commit of its reply, so a fetch of a partition it added names that commit. A
// sync that keeps the assignment raises nothing.
func TestSyncConsumerGroup_RaisesTheWatermarkOnlyWhenTheAssignmentChanges(t *testing.T) {
	client, serverConn := newPipeClient(t)
	// The join installs no owner, so the first sync lists no partition.
	commit, partitions := uint64(10), []uint32{}
	server := servePartitionOperations(t, serverConn, func(_ int, read request) []byte {
		if read.code() != uint32(command.SyncGroupCode) {
			return replyFrame(vsr.OperationNonReplicated, fetchBody(fetchSection{partition: 1, next: 1}))
		}
		answer := replyFrame(vsr.OperationNonReplicated, assignmentBody(7, partitions...))
		binary.LittleEndian.PutUint64(answer[testMetadataCommitOffset:], commit)
		return answer
	})
	streamId, topicId, consumer := groupConsumer(t)
	syncAssignment := func() {
		_, err := client.SyncConsumerGroup(context.Background(), streamId, topicId, consumer.Id)
		require.NoError(t, err)
	}
	fetchPartition := func() {
		_, err := client.FetchMessages(context.Background(), streamId, topicId, consumer,
			[]iggcon.FetchMessagesTarget{{PartitionId: 1, Strategy: iggcon.NextPollingStrategy()}},
			1, false, deferredOptions(0, 2*time.Second))
		require.NoError(t, err)
	}

	syncAssignment()
	commit, partitions = 20, []uint32{1}
	syncAssignment()
	fetchPartition()
	commit = 30
	syncAssignment()
	fetchPartition()

	var floors []uint64
	for _, read := range server.recorded() {
		if read.code() == uint32(command.FetchMessagesCode) {
			floors = append(floors, stampedContext(t, read).MetadataOp)
		}
	}
	assert.Equal(t, []uint64{20, 20}, floors, "a fetch names the commit of the sync that added its partition")
}
