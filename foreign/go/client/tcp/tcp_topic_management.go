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

	binaryserialization "github.com/apache/iggy/foreign/go/binary_serialization"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
)

func (c *IggyTcpClient) GetTopics(ctx context.Context, streamId iggcon.Identifier) ([]iggcon.Topic, error) {
	return readWholeList(ctx, c, func(ctx context.Context, query iggcon.PageQuery) (*iggcon.Page[iggcon.Topic], error) {
		return c.GetTopicsPage(ctx, streamId, iggcon.NamedPageQuery{PageQuery: query})
	})
}

func (c *IggyTcpClient) GetTopicsPage(ctx context.Context, streamId iggcon.Identifier, query iggcon.NamedPageQuery) (*iggcon.Page[iggcon.Topic], error) {
	buffer, err := c.do(ctx, &command.GetTopics{StreamId: streamId, Query: query})
	if err != nil {
		return nil, err
	}
	return binaryserialization.DeserializeTopicsPage(buffer)
}

func (c *IggyTcpClient) GetTopic(ctx context.Context, streamId iggcon.Identifier, topicId iggcon.Identifier) (*iggcon.TopicDetails, error) {
	buffer, err := c.do(ctx, &command.GetTopic{StreamId: streamId, TopicId: topicId})
	if err != nil {
		return nil, err
	}
	if len(buffer) == 0 {
		return nil, ierror.ErrTopicIdNotFound
	}

	topic, err := binaryserialization.DeserializeTopic(buffer)
	if err != nil {
		return nil, err
	}

	return topic, nil
}

func (c *IggyTcpClient) CreateTopic(
	ctx context.Context,
	streamId iggcon.Identifier,
	name string,
	options *iggcon.TopicOptions,
) (*iggcon.TopicDetails, error) {
	if len(name) == 0 || len(name) > MaxStringLength {
		return nil, ierror.ErrInvalidTopicName
	}
	request := &command.CreateTopic{StreamId: streamId, Name: name}
	if options != nil {
		request.Options = *options
	}
	if request.Options.PartitionsCount != nil && *request.Options.PartitionsCount > MaxPartitionCount {
		return nil, ierror.ErrTooManyPartitions
	}
	buffer, err := c.do(ctx, request)
	if err != nil {
		return nil, err
	}
	topic, err := binaryserialization.DeserializeTopic(buffer)
	return topic, err
}

func (c *IggyTcpClient) UpdateTopic(
	ctx context.Context,
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	update iggcon.TopicUpdate,
) error {
	_, err := c.do(ctx, &command.UpdateTopic{
		StreamId:                     streamId,
		TopicId:                      topicId,
		Name:                         update.Name,
		MessageExpiry:                update.MessageExpiry,
		MaxTopicSize:                 update.MaxTopicSize,
		TieredStorage:                update.TieredStorage,
		LocalRetentionAge:            update.LocalRetentionAge,
		LocalRetentionSize:           update.LocalRetentionSize,
		FreshUploadInterval:          update.FreshUploadInterval,
		ConsumerOffsetUploadInterval: update.ConsumerOffsetUploadInterval,
		PositionsPublishInterval:     update.PositionsPublishInterval,
		TombstoneGrace:               update.TombstoneGrace,
		PositionsResumeTimeout:       update.PositionsResumeTimeout,
		LongTermRewriteMaxInterval:   update.LongTermRewriteMaxInterval,
		GeoMode:                      update.GeoMode,
		ReadCacheSize:                update.ReadCacheSize,
		ReadAhead:                    update.ReadAhead,
		Reset:                        update.Reset,
		RawReset:                     update.RawReset,
		Options:                      update.Options,
	})
	return err
}

func (c *IggyTcpClient) DeleteTopic(ctx context.Context, streamId, topicId iggcon.Identifier) error {
	_, err := c.do(ctx, &command.DeleteTopic{StreamId: streamId, TopicId: topicId})
	if err != nil {
		return err
	}
	c.dropTopicCache(streamId, topicId)
	return nil
}
