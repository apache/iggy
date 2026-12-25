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

package reader

import (
	"context"
	"errors"
	"log/slog"
	"slices"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
)

// shadowStreamPrefix starts the name of a shadow stream, which is
// __shadow_{origin}_{stream}. The name is the only link from it to the stream
// that it shadows.
const shadowStreamPrefix = "__shadow_"

// logCatalog finds and opens the topics of a geo consumer.
type logCatalog interface {
	findLocal(ctx context.Context) (localTopic, error)
	openLocal(ctx context.Context) (logConsumer, error)
	// findNames returns the current names of the stream and the topic.
	findNames(ctx context.Context) (topicNames, error)
	// shadowStreams returns every shadow stream that the user may list.
	shadowStreams(ctx context.Context) ([]shadowStream, error)
	// findTopic returns the topic named topic in shadow, or false when the stream
	// of that id has another name or origin, or holds none.
	findTopic(ctx context.Context, shadow shadowStream, topic string) (shadowTopic, bool, error)
	// openShadow opens the consumer of the topic that findTopic found. After a lost
	// session the consumer joins again only while findTopic still returns found.
	openShadow(ctx context.Context, shadow shadowStream, topic string, found shadowTopic) (logConsumer, error)
}

// logConsumer is what a geo consumer needs of the IggyConsumer of one topic.
type logConsumer interface {
	hold(ctx context.Context) error
	takeHeld() (ReceivedMessage, bool)
	countUncounted()
	Commit(ctx context.Context, checkpoint iggcon.Checkpoint) error
	Mark(checkpoint iggcon.Checkpoint) error
	Seek(ctx context.Context, partitionID uint32, start iggcon.PollingStrategy) error
	Shutdown(ctx context.Context) error
}

type topicNames struct {
	stream, topic string
}

type localTopic struct {
	names topicNames
	// shadowOrigin is set when the stream is a shadow stream.
	shadowOrigin string
	geo          bool
}

type shadowStream struct {
	id           uint32
	name, origin string
}

// shadowTopic tells a topic from another one that took its name or its id.
type shadowTopic struct {
	id        uint32
	createdAt uint64
}

type clientCatalog struct {
	client   iggcon.Client
	stream   iggcon.Identifier
	topic    iggcon.Identifier
	consumer iggcon.Consumer
	group    string
	options  []Option
	logger   *slog.Logger
}

func (c *clientCatalog) findLocal(ctx context.Context) (localTopic, error) {
	stream, err := c.findStream(ctx)
	if err != nil {
		return localTopic{}, err
	}
	topic, err := c.findTopicOfStream(ctx)
	if err != nil {
		return localTopic{}, err
	}
	origin, _ := stream.ShadowOrigin()
	return localTopic{
		names:        topicNames{stream: stream.Name, topic: topic.Name},
		shadowOrigin: origin,
		geo:          topic.TopicType == iggcon.TopicTypeGeo,
	}, nil
}

// findStream fails for a missing stream, which GetStream answers with nil.
func (c *clientCatalog) findStream(ctx context.Context) (*iggcon.StreamDetails, error) {
	stream, err := c.client.GetStream(ctx, c.stream)
	if err == nil && stream == nil {
		err = ierror.ErrStreamIdNotFound
	}
	return stream, err
}

// findTopicOfStream fails for a missing topic, which GetTopic answers with nil.
func (c *clientCatalog) findTopicOfStream(ctx context.Context) (*iggcon.TopicDetails, error) {
	topic, err := c.client.GetTopic(ctx, c.stream, c.topic)
	if err == nil && topic == nil {
		err = ierror.ErrTopicIdNotFound
	}
	return topic, err
}

func (c *clientCatalog) openLocal(ctx context.Context) (logConsumer, error) {
	return c.open(ctx, c.stream, c.topic)
}

func (c *clientCatalog) findNames(ctx context.Context) (topicNames, error) {
	var names topicNames
	var err error
	if names.stream, err = c.stream.String(); err != nil {
		stream, err := c.findStream(ctx)
		if err != nil {
			return topicNames{}, err
		}
		names.stream = stream.Name
	}
	if names.topic, err = c.topic.String(); err != nil {
		topic, err := c.findTopicOfStream(ctx)
		if err != nil {
			return topicNames{}, err
		}
		names.topic = topic.Name
	}
	return names, nil
}

func (c *clientCatalog) shadowStreams(ctx context.Context) ([]shadowStream, error) {
	filter := shadowStreamPrefix
	query := iggcon.NamedPageQuery{PageQuery: iggcon.PageQuery{Limit: iggcon.MaxPageLimit}, Name: &filter}
	var shadows []shadowStream
	for {
		page, err := c.client.GetStreamsPage(ctx, query)
		if err != nil {
			return nil, err
		}
		for _, stream := range page.Items {
			if origin, ok := stream.ShadowOrigin(); ok {
				shadows = append(shadows, shadowStream{id: stream.Id, name: stream.Name, origin: origin})
			}
		}
		if page.Next == nil {
			return shadows, nil
		}
		query.Cursor = page.Next
	}
}

func (c *clientCatalog) findTopic(ctx context.Context, shadow shadowStream, topic string) (shadowTopic, bool, error) {
	streamId, err := iggcon.NewIdentifier(shadow.id)
	if err != nil {
		return shadowTopic{}, false, err
	}
	stream, err := c.client.GetStream(ctx, streamId)
	if missingLog(err) {
		return shadowTopic{}, false, nil
	}
	if err != nil {
		return shadowTopic{}, false, err
	}
	// Another stream can take the id of a deleted one.
	if stream == nil || stream.Name != shadow.name {
		return shadowTopic{}, false, nil
	}
	if origin, ok := stream.ShadowOrigin(); !ok || origin != shadow.origin {
		return shadowTopic{}, false, nil
	}
	for _, held := range stream.Topics {
		if held.Name == topic {
			return shadowTopic{id: held.Id, createdAt: held.CreatedAt}, true, nil
		}
	}
	if len(stream.Topics) >= int(stream.TopicsCount) {
		return shadowTopic{}, false, nil
	}
	topicId, err := iggcon.NewIdentifier(topic)
	if err != nil {
		return shadowTopic{}, false, err
	}
	found, err := c.client.GetTopic(ctx, streamId, topicId)
	if missingLog(err) {
		return shadowTopic{}, false, nil
	}
	if err != nil {
		return shadowTopic{}, false, err
	}
	if found == nil {
		return shadowTopic{}, false, nil
	}
	return shadowTopic{id: found.Id, createdAt: found.CreatedAt}, true, nil
}

// openShadow names the stream and the topic by id, so that the reader still
// leaves its group after the peer renames one of them.
func (c *clientCatalog) openShadow(ctx context.Context, shadow shadowStream, topic string, found shadowTopic) (logConsumer, error) {
	streamId, err := iggcon.NewIdentifier(shadow.id)
	if err != nil {
		return nil, err
	}
	topicId, err := iggcon.NewIdentifier(found.id)
	if err != nil {
		return nil, err
	}
	if err := c.createGroup(ctx, streamId, topicId); err != nil {
		return nil, err
	}
	return c.open(ctx, streamId, topicId, func(cfg *config) {
		cfg.rejoinCheck = func(ctx context.Context) error {
			current, holds, err := c.findTopic(ctx, shadow, topic)
			if err == nil && (!holds || current != found) {
				err = ierror.TopicNameNotFound{TopicName: topic, StreamId: shadow.name}
			}
			return err
		}
	})
}

func (c *clientCatalog) open(ctx context.Context, streamId, topicId iggcon.Identifier, extra ...Option) (logConsumer, error) {
	options := append(slices.Clone(c.options), extra...)
	consumer, err := NewIggyConsumer(ctx, c.client, streamId, topicId, c.consumer, options...)
	if err != nil {
		return nil, err
	}
	return consumer, nil
}

// createGroup creates the group on a shadow topic that has none, since an
// application cannot create it before the shadow appears. It abandons a create
// with an unknown outcome, which would block the metadata writes of the
// client, and the next try of the shadow looks the group up again.
func (c *clientCatalog) createGroup(ctx context.Context, streamId, topicId iggcon.Identifier) error {
	group, err := c.client.GetConsumerGroup(ctx, streamId, topicId, c.consumer.Id)
	if err != nil || group != nil {
		return err
	}
	_, err = c.client.CreateConsumerGroup(ctx, streamId, topicId, c.group)
	if errors.Is(err, ierror.ErrConsumerGroupNameAlreadyExists) {
		return nil
	}
	var unknown ierror.OperationUncertain
	if errors.As(err, &unknown) {
		if abandonErr := c.client.AbandonOperation(context.WithoutCancel(ctx), unknown.OperationID); abandonErr != nil {
			c.logger.Warn("Failed to abandon an operation with an unknown outcome", "operation", unknown.OperationID, "error", abandonErr)
		}
	}
	return err
}

// missingLog reports whether err says that the stream or the topic of a log does not exist.
func missingLog(err error) bool {
	return errors.Is(err, ierror.ErrStreamIdNotFound) || errors.Is(err, ierror.ErrStreamNameNotFound) ||
		errors.Is(err, ierror.ErrTopicIdNotFound) || errors.Is(err, ierror.ErrTopicNameNotFound)
}
