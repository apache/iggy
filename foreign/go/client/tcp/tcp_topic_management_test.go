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
	"strings"
	"testing"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/vsr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateTopic_DecodesTheCreatedTopic(t *testing.T) {
	client, serverConn := newPipeClient(t)
	body := append(resultSection(), topicDetailsBody(t, 3)...)
	body = append(body, partitionDetailsBody(1, []uint8{0, 1, 2}, []uint8{0})...)
	body = append(body, partitionDetailsBody(2, nil, nil)...)
	body = append(body, partitionDetailsBody(3, []uint8{2, 0, 1}, []uint8{2, 0, 1})...)
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationCreateTopic, body)
	})

	partitions := uint32(3)
	topic, err := client.CreateTopic(context.Background(),
		numericIdentifier(t, 1), "orders", &iggcon.TopicOptions{PartitionsCount: &partitions})
	require.NoError(t, err)
	assert.Equal(t, uint32(3), topic.PartitionsCount)
	assert.Equal(t, "orders", topic.Name)
	require.Len(t, topic.Partitions, 3)
	assert.Equal(t, []uint8{0, 1, 2}, topic.Partitions[0].Members)
	assert.Equal(t, []uint8{0}, topic.Partitions[0].InSyncMembers)
	assert.Empty(t, topic.Partitions[1].Members)
	assert.Empty(t, topic.Partitions[1].InSyncMembers)
	assert.Equal(t, uint32(3), topic.Partitions[2].Id)
	assert.Equal(t, []uint8{2, 0, 1}, topic.Partitions[2].Members)
	assert.Equal(t, []uint8{2, 0, 1}, topic.Partitions[2].InSyncMembers)
}

func TestCreateTopic_RejectsInvalidArgumentsWithoutWriting(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationCreateTopic, resultSection())
	})

	streamId := numericIdentifier(t, 1)
	tests := []struct {
		name       string
		topicName  string
		partitions uint32
		want       error
	}{
		{name: "empty name", topicName: "", partitions: 1,
			want: ierror.ErrInvalidTopicName},
		{name: "oversized name", topicName: strings.Repeat("x", MaxStringLength+1),
			partitions: 1, want: ierror.ErrInvalidTopicName},
		{name: "too many partitions", topicName: "orders",
			partitions: MaxPartitionCount + 1, want: ierror.ErrTooManyPartitions},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := client.CreateTopic(context.Background(), streamId,
				test.topicName, &iggcon.TopicOptions{PartitionsCount: &test.partitions})
			assert.ErrorIs(t, err, test.want)
		})
	}
	assert.Empty(t, server.recorded())
}

func TestUpdateTopic_RejectsInvalidArgumentsWithoutWriting(t *testing.T) {
	client, serverConn := newPipeClient(t)
	server := serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationUpdateTopicResolved, resultSection())
	})

	streamId := numericIdentifier(t, 1)
	topicId := numericIdentifier(t, 2)

	empty := ""
	serverDefault := iggcon.IggyExpiryServerDefault
	tests := []struct {
		name   string
		update iggcon.TopicUpdate
		want   error
	}{
		{name: "empty name", update: iggcon.TopicUpdate{Name: &empty}, want: ierror.ErrInvalidTopicName},
		{name: "nothing to change", update: iggcon.TopicUpdate{}, want: ierror.ErrInvalidCommand},
		{name: "sentinel only", update: iggcon.TopicUpdate{MessageExpiry: &serverDefault}, want: ierror.ErrInvalidCommand},
		{name: "create-only reset", update: iggcon.TopicUpdate{Reset: []iggcon.TopicOptionKey{iggcon.TopicOptionSegmentSize}}, want: ierror.ErrOptionNotUpdatable},
		{name: "unknown reset", update: iggcon.TopicUpdate{Reset: []iggcon.TopicOptionKey{"not_a_key"}}, want: ierror.ErrUnsupportedOptionKey},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := client.UpdateTopic(context.Background(), streamId, topicId, test.update)
			assert.ErrorIs(t, err, test.want)
		})
	}
	assert.Empty(t, server.recorded())
}

func TestUpdateTopic_AcceptsACommittedUpdate(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, read request) []byte {
		reply := committedReply(read, 0)
		reply[replyFrameOffsetOperation] = byte(vsr.OperationUpdateTopicResolved)
		return reply
	})

	name := "renamed"
	assert.NoError(t, client.UpdateTopic(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 2),
		iggcon.TopicUpdate{Name: &name, Reset: []iggcon.TopicOptionKey{iggcon.TopicOptionMaxTopicSize}}))
}

func TestGetTopics_DecodesTheRoster(t *testing.T) {
	client, serverConn := newPipeClient(t)
	body := pageBody(nil, topicDetailsBody(t, 3), topicDetailsBody(t, 5))
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, body)
	})

	topics, err := client.GetTopics(context.Background(), numericIdentifier(t, 1))
	require.NoError(t, err)
	require.Len(t, topics, 2)
	assert.Equal(t, uint32(3), topics[0].PartitionsCount)
	assert.Equal(t, uint32(5), topics[1].PartitionsCount)
}

// The server answers a missing topic with an empty reply, and the Rust SDK
// returns None for it.
func TestGetTopic_ReturnsNoTopicAndNoErrorForAMissingTopic(t *testing.T) {
	client, serverConn := newPipeClient(t)
	serve(serverConn, func(_ int, _ request) []byte {
		return replyFrame(vsr.OperationNonReplicated, nil)
	})

	topic, err := client.GetTopic(context.Background(),
		numericIdentifier(t, 1), numericIdentifier(t, 2))
	require.NoError(t, err)
	assert.Nil(t, topic)
}
