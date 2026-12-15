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

package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
)

type Options struct {
	protocol   iggcon.Protocol
	tcpOptions []tcp.Option
	logger     *slog.Logger
	encryptor  iggcon.Encryptor
}

func GetDefaultOptions() Options {
	return Options{
		protocol:   iggcon.Tcp,
		tcpOptions: nil,
		logger:     slog.New(slog.DiscardHandler),
	}
}

type Option func(*Options)

// WithTcp sets the client protocol to TCP and applies custom TCP options.
func WithTcp(tcpOpts ...tcp.Option) Option {
	return func(opts *Options) {
		opts.protocol = iggcon.Tcp
		opts.tcpOptions = tcpOpts
	}
}

// WithLogger sets the logger for the Iggy client and its underlying transport.
// This logger is used by the heartbeat and forwarded to the transport.
// When no logger is provided, all internal log output is silently discarded.
func WithLogger(logger *slog.Logger) Option {
	return func(opts *Options) {
		if logger == nil {
			return
		}
		opts.logger = logger
	}
}

// WithEncryptor encrypts the payload and the user headers of each message
// that SendMessages sends, and decrypts those of each message that
// PollMessages returns. A nil encryptor leaves messages as they are, and
// NewIggyClient refuses a nil *iggcon.Aes256GcmEncryptor with
// ierror.ErrInvalidConfiguration.
//
// With an encryptor, PollMessages refuses CommitOnRead with
// ierror.ErrInvalidConfiguration: the server would store the offset of a
// batch before the client decrypts it, so a batch that fails to decrypt
// would be skipped. A reader.PartitionReader cannot read through the client,
// because it would return the messages still encrypted.
func WithEncryptor(encryptor iggcon.Encryptor) Option {
	return func(opts *Options) {
		opts.encryptor = encryptor
	}
}

type IggyClient struct {
	iggcon.Client
	encryptor iggcon.Encryptor
}

var (
	_ iggcon.Client = IggyClient{}
	_ iggcon.Client = (*IggyClient)(nil)
)

// operationStarter is a client of the protocol that can start a call before it gets it.
type operationStarter interface {
	OperationContext(ctx context.Context) (context.Context, context.CancelFunc)
}

// Unwrap is the client of the protocol, which a reader.PartitionReader reads through.
// It is nil for a client with an encryptor, whose messages the reader would not decrypt.
func (c *IggyClient) Unwrap() iggcon.Client {
	if c.encryptor != nil {
		return nil
	}
	return c.Client
}

// NewIggyClient creates the IggyClient instance without connecting.
// Call Connect to establish the connection to the server.
// If no Option is provided, NewIggyClient will create a default TCP client.
func NewIggyClient(options ...Option) (iggcon.Client, error) {
	opts := GetDefaultOptions()

	for _, opt := range options {
		opt(&opts)
	}
	// A nil pointer makes the interface non-nil, so the first send would panic.
	if encryptor, ok := opts.encryptor.(*iggcon.Aes256GcmEncryptor); ok && encryptor == nil {
		return nil, fmt.Errorf("%w: the encryptor is a nil *Aes256GcmEncryptor", ierror.ErrInvalidConfiguration)
	}

	var cli *tcp.IggyTcpClient
	switch opts.protocol {
	case iggcon.Tcp:
		cli = tcp.NewIggyTcpClient(opts.logger, opts.tcpOptions...)
	default:
		return nil, fmt.Errorf("unknown protocol type: %v", opts.protocol)
	}
	return &IggyClient{Client: cli, encryptor: opts.encryptor}, nil
}

// SendMessages sends messages as the client of the protocol does. With an
// encryptor, it sends encrypted copies and leaves messages unchanged. A
// message that encryption makes longer than iggcon.MaxPayloadSize or
// iggcon.MaxUserHeadersSize fails the send with ierror.ErrTooBigMessagePayload
// or ierror.ErrTooBigUserHeaders, because consumers would refuse it.
func (c IggyClient) SendMessages(
	ctx context.Context,
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	partitioning iggcon.Partitioning,
	messages []iggcon.IggyMessage,
) (*iggcon.SendMessagesResponse, error) {
	if c.encryptor == nil {
		return c.Client.SendMessages(ctx, streamId, topicId, partitioning, messages)
	}
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	// The call starts before encryption, so a sign-in during encryption ends it
	// instead of moving it to the new session, and encryption counts against
	// its timeout.
	if starter, ok := c.Client.(operationStarter); ok {
		var cancel context.CancelFunc
		ctx, cancel = starter.OperationContext(ctx)
		defer cancel()
	}
	// The client of the protocol returns ErrTransientNotAccepted for a send
	// whose context ends before it is written, and so do the checks here.
	if ctx.Err() != nil {
		return nil, ierror.ErrTransientNotAccepted
	}
	encrypted := make([]iggcon.IggyMessage, 0, len(messages))
	for _, message := range messages {
		payload, err := c.encrypt(message.Payload)
		if err != nil {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, ierror.ErrTransientNotAccepted
		}
		if len(payload) > iggcon.MaxPayloadSize {
			return nil, ierror.ErrTooBigMessagePayload
		}
		message.Payload = payload
		message.Header.PayloadLength = uint32(len(payload))
		if len(message.UserHeaders) > 0 {
			userHeaders, err := c.encrypt(message.UserHeaders)
			if err != nil {
				return nil, err
			}
			if ctx.Err() != nil {
				return nil, ierror.ErrTransientNotAccepted
			}
			if len(userHeaders) > iggcon.MaxUserHeadersSize {
				return nil, ierror.ErrTooBigUserHeaders
			}
			message.UserHeaders = userHeaders
			message.Header.UserHeaderLength = uint32(len(userHeaders))
		}
		encrypted = append(encrypted, message)
	}
	return c.Client.SendMessages(ctx, streamId, topicId, partitioning, encrypted)
}

// encrypt gives a custom encryptor a copy of data, so it cannot change the
// caller's messages. The built-in one never writes to its input.
func (c IggyClient) encrypt(data []byte) ([]byte, error) {
	if _, builtIn := c.encryptor.(*iggcon.Aes256GcmEncryptor); !builtIn {
		data = bytes.Clone(data)
	}
	return c.encryptor.Encrypt(data)
}

// PollMessages polls messages as the client of the protocol does. With an
// encryptor, it refuses CommitOnRead with ierror.ErrInvalidConfiguration, and
// returns the messages decrypted or fails with ierror.ErrCannotDecryptData.
// The request timeout of options covers decryption too: a poll whose context
// ends before the last message is decrypted fails with ierror.ErrTransientNotAccepted.
func (c IggyClient) PollMessages(
	ctx context.Context,
	streamId iggcon.Identifier,
	topicId iggcon.Identifier,
	partitionId uint32,
	consumer iggcon.Consumer,
	strategy iggcon.PollingStrategy,
	options iggcon.PollOptions,
) (*iggcon.PolledMessage, error) {
	if c.encryptor == nil {
		return c.Client.PollMessages(ctx, streamId, topicId, partitionId, consumer, strategy, options)
	}
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	if options.Commit.Kind == iggcon.CommitOnRead {
		return nil, fmt.Errorf("%w: the server would store the offset of messages that fail to decrypt; "+
			"poll with a manual commit and store the offset after decrypting", ierror.ErrInvalidConfiguration)
	}
	ctx, cancel := context.WithTimeout(ctx, options.RequestTimeout())
	defer cancel()
	polled, err := c.Client.PollMessages(ctx, streamId, topicId, partitionId, consumer, strategy, options)
	if err != nil {
		return nil, err
	}
	for i := range polled.Messages {
		// The client of the protocol returns this for a poll that its context
		// ends, and the poll stored no offset.
		if ctx.Err() != nil {
			return nil, ierror.ErrTransientNotAccepted
		}
		message := &polled.Messages[i]
		// The fields of a batch lie in one buffer. Clip keeps an encryptor that
		// appends to its input from writing over the next field.
		payload, err := c.encryptor.Decrypt(slices.Clip(message.Payload))
		if err != nil {
			return nil, fmt.Errorf("payload of the message at offset %d: %w", message.Header.Offset, err)
		}
		message.Payload = payload
		message.Header.PayloadLength = uint32(len(payload))
		if len(message.UserHeaders) > 0 {
			if ctx.Err() != nil {
				return nil, ierror.ErrTransientNotAccepted
			}
			userHeaders, err := c.encryptor.Decrypt(slices.Clip(message.UserHeaders))
			if err != nil {
				return nil, fmt.Errorf("user headers of the message at offset %d: %w", message.Header.Offset, err)
			}
			message.UserHeaders = userHeaders
			message.Header.UserHeaderLength = uint32(len(userHeaders))
		}
	}
	if ctx.Err() != nil {
		return nil, ierror.ErrTransientNotAccepted
	}
	return polled, nil
}

func (c *IggyClient) GetClusterMembersPage(ctx context.Context, query iggcon.PageQuery) (*iggcon.ClusterMembers, error) {
	return clusterCall(ctx, c.Client, query, iggcon.ClusterClient.GetClusterMembersPage)
}

func (c *IggyClient) GetClusterOperation(ctx context.Context, selector iggcon.ClusterOperationSelector, query iggcon.PageQuery) (*iggcon.ClusterOperation, error) {
	return clusterCall(ctx, c.Client, query, func(cluster iggcon.ClusterClient, ctx context.Context, page iggcon.PageQuery) (*iggcon.ClusterOperation, error) {
		return cluster.GetClusterOperation(ctx, selector, page)
	})
}

func clusterCall[Request, Response any](ctx context.Context, transport iggcon.Client, request Request,
	call func(iggcon.ClusterClient, context.Context, Request) (*Response, error),
) (*Response, error) {
	cluster, ok := transport.(iggcon.ClusterClient)
	if !ok {
		return nil, errors.ErrUnsupported
	}
	return call(cluster, ctx, request)
}

func (c *IggyClient) AdmitClusterNode(ctx context.Context, request iggcon.AdmitClusterNode) (*iggcon.ClusterMutation, error) {
	return clusterCall(ctx, c.Client, request, iggcon.ClusterClient.AdmitClusterNode)
}

func (c *IggyClient) CancelClusterOperation(ctx context.Context, request iggcon.CancelClusterOperation) (*iggcon.ClusterMutation, error) {
	return clusterCall(ctx, c.Client, request, iggcon.ClusterClient.CancelClusterOperation)
}

func (c *IggyClient) MoveClusterPartition(ctx context.Context, request iggcon.MoveClusterPartition) (*iggcon.ClusterMutation, error) {
	return clusterCall(ctx, c.Client, request, iggcon.ClusterClient.MoveClusterPartition)
}

func (c *IggyClient) EvacuateClusterNode(ctx context.Context, request iggcon.EvacuateClusterNode) (*iggcon.ClusterMutation, error) {
	return clusterCall(ctx, c.Client, request, iggcon.ClusterClient.EvacuateClusterNode)
}

func (c *IggyClient) RedistributeClusterNodes(ctx context.Context, request iggcon.RedistributeClusterNodes) (*iggcon.ClusterMutation, error) {
	return clusterCall(ctx, c.Client, request, iggcon.ClusterClient.RedistributeClusterNodes)
}

func (c *IggyClient) ReplaceClusterNode(ctx context.Context, request iggcon.ReplaceClusterNode) (*iggcon.ClusterMutation, error) {
	return clusterCall(ctx, c.Client, request, iggcon.ClusterClient.ReplaceClusterNode)
}

func (c *IggyClient) MaintainClusterNode(ctx context.Context, request iggcon.MaintainClusterNode) (*iggcon.ClusterMutation, error) {
	return clusterCall(ctx, c.Client, request, iggcon.ClusterClient.MaintainClusterNode)
}

func (c *IggyClient) PromoteMetadataVoters(ctx context.Context, request iggcon.PromoteMetadataVoters) (*iggcon.ClusterMutation, error) {
	return clusterCall(ctx, c.Client, request, iggcon.ClusterClient.PromoteMetadataVoters)
}

func (c *IggyClient) RemoveMetadataVoter(ctx context.Context, request iggcon.RemoveMetadataVoter) (*iggcon.ClusterMutation, error) {
	return clusterCall(ctx, c.Client, request, iggcon.ClusterClient.RemoveMetadataVoter)
}

func (c *IggyClient) ActivateRelease(ctx context.Context, request iggcon.ActivateRelease) (*iggcon.ClusterMutation, error) {
	return clusterCall(ctx, c.Client, request, iggcon.ClusterClient.ActivateRelease)
}
