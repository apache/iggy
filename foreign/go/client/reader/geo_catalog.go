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
	holdsTopic(ctx context.Context, stream, topic string) (bool, error)
	openShadow(ctx context.Context, stream, topic string) (logConsumer, error)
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
	name, origin string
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
	stream, err := c.client.GetStream(ctx, c.stream)
	if err != nil {
		return localTopic{}, err
	}
	topic, err := c.client.GetTopic(ctx, c.stream, c.topic)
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

func (c *clientCatalog) openLocal(ctx context.Context) (logConsumer, error) {
	return c.open(ctx, c.stream, c.topic)
}

func (c *clientCatalog) findNames(ctx context.Context) (topicNames, error) {
	var names topicNames
	var err error
	if names.stream, err = c.stream.String(); err != nil {
		stream, err := c.client.GetStream(ctx, c.stream)
		if err != nil {
			return topicNames{}, err
		}
		names.stream = stream.Name
	}
	if names.topic, err = c.topic.String(); err != nil {
		topic, err := c.client.GetTopic(ctx, c.stream, c.topic)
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
				shadows = append(shadows, shadowStream{name: stream.Name, origin: origin})
			}
		}
		if page.Next == nil {
			return shadows, nil
		}
		query.Cursor = page.Next
	}
}

func (c *clientCatalog) holdsTopic(ctx context.Context, stream, topic string) (bool, error) {
	streamId, topicId, err := namedTopic(stream, topic)
	if err != nil {
		return false, err
	}
	_, err = c.client.GetTopic(ctx, streamId, topicId)
	if missingLog(err) {
		return false, nil
	}
	return err == nil, err
}

func (c *clientCatalog) openShadow(ctx context.Context, stream, topic string) (logConsumer, error) {
	streamId, topicId, err := namedTopic(stream, topic)
	if err != nil {
		return nil, err
	}
	if err := c.createGroup(ctx, streamId, topicId); err != nil {
		return nil, err
	}
	return c.open(ctx, streamId, topicId)
}

func (c *clientCatalog) open(ctx context.Context, streamId, topicId iggcon.Identifier) (logConsumer, error) {
	consumer, err := NewIggyConsumer(ctx, c.client, streamId, topicId, c.consumer, c.options...)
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
	_, err := c.client.GetConsumerGroup(ctx, streamId, topicId, c.consumer.Id)
	if !errors.Is(err, ierror.ErrConsumerGroupIdNotFound) && !errors.Is(err, ierror.ErrConsumerGroupNameNotFound) {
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

func namedTopic(stream, topic string) (streamId, topicId iggcon.Identifier, err error) {
	if streamId, err = iggcon.NewIdentifier(stream); err != nil {
		return streamId, topicId, err
	}
	topicId, err = iggcon.NewIdentifier(topic)
	return streamId, topicId, err
}

// missingLog reports whether err says that the stream or the topic of a log does not exist.
func missingLog(err error) bool {
	return errors.Is(err, ierror.ErrStreamIdNotFound) || errors.Is(err, ierror.ErrStreamNameNotFound) ||
		errors.Is(err, ierror.ErrTopicIdNotFound) || errors.Is(err, ierror.ErrTopicNameNotFound)
}
