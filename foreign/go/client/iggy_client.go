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
	"time"

	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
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
// NewIggyClient refuses a nil *iggcon.Aes256GcmEncryptor and one without a key
// with ierror.ErrInvalidConfiguration.
//
// With an encryptor, PollMessages refuses CommitOnRead with
// ierror.ErrInvalidConfiguration: the server would store the offset of a
// batch before the client decrypts it, so a batch that fails to decrypt
// would be skipped. A reader.PartitionReader cannot read through the client,
// because it would return the messages still encrypted.
//
// S2 compression applies to the encrypted payload. The Rust SDK has none, so
// the two SDKs read each other's messages only without it.
func WithEncryptor(encryptor iggcon.Encryptor) Option {
	return func(opts *Options) {
		opts.encryptor = encryptor
	}
}

type IggyClient struct {
	iggcon.Client
	encryptor iggcon.Encryptor
	// encryptorTurn is the lock of a custom encryptor, shared by copies of the client.
	encryptorTurn chan struct{}
}

func newIggyClient(transport iggcon.Client, encryptor iggcon.Encryptor) *IggyClient {
	return &IggyClient{Client: transport, encryptor: encryptor, encryptorTurn: make(chan struct{}, 1)}
}

var (
	_ iggcon.Client = IggyClient{}
	_ iggcon.Client = (*IggyClient)(nil)
)

// callTransport is a client of the protocol that lets the encryption around a
// call count as part of it. tcp.IggyTcpClient documents the methods.
type callTransport interface {
	OperationContext(ctx context.Context) (context.Context, context.CancelFunc)
	DeferredContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc)
	SessionErr(ctx context.Context) error
	SessionDone(ctx context.Context) <-chan struct{}
	CheckSendSize(streamId, topicId iggcon.Identifier, partitioning iggcon.Partitioning,
		messagesCount int, payloads, userHeaders uint64) error
	PayloadCompression() iggcon.IggyMessageCompression
	SendCompressedMessages(ctx context.Context, streamId, topicId iggcon.Identifier, partitioning iggcon.Partitioning,
		messages []iggcon.IggyMessage) (*iggcon.SendMessagesResponse, error)
}

var _ callTransport = (*tcp.IggyTcpClient)(nil)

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
// It refuses the TCP options that Connect would refuse, such as an empty
// tcp.WithClientRack, with ierror.ErrInvalidConfiguration.
func NewIggyClient(options ...Option) (iggcon.Client, error) {
	opts := GetDefaultOptions()

	for _, opt := range options {
		opt(&opts)
	}
	// A nil pointer and the zero value have no key, so they fail every call.
	if encryptor, ok := opts.encryptor.(*iggcon.Aes256GcmEncryptor); ok {
		if _, err := encryptor.Encrypt(nil); err != nil {
			return nil, fmt.Errorf("%w: the Aes256GcmEncryptor has no key; create it with NewAes256GcmEncryptor",
				ierror.ErrInvalidConfiguration)
		}
	}

	var cli *tcp.IggyTcpClient
	switch opts.protocol {
	case iggcon.Tcp:
		cli = tcp.NewIggyTcpClient(opts.logger, opts.tcpOptions...)
	default:
		return nil, fmt.Errorf("unknown protocol type: %v", opts.protocol)
	}
	if err := cli.ConfigErr(); err != nil {
		return nil, err
	}
	return newIggyClient(cli, opts.encryptor), nil
}

// SendMessages sends messages as the client of the protocol does. With an
// encryptor, it sends encrypted copies and changes messages only to set the
// missing ids, so a second send of the batch keeps them. A message that
// encryption makes longer than iggcon.MaxPayloadSize or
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
	compression := iggcon.MESSAGE_COMPRESSION_NONE
	// The call starts before encryption, so a sign-in during encryption ends it
	// instead of moving it to the new session, and encryption counts against
	// its timeout.
	transport, ok := c.Client.(callTransport)
	if ok {
		var cancel context.CancelFunc
		ctx, cancel = transport.OperationContext(ctx)
		defer cancel()
		compression = transport.PayloadCompression()
	}
	if err := callEnded(ctx, transport); err != nil {
		return nil, err
	}
	// Messages can share one payload, so a small batch can need gigabytes of ciphertext.
	checkSize := func(payloads, userHeaders uint64) error {
		if transport == nil {
			return nil
		}
		return transport.CheckSendSize(streamId, topicId, partitioning, len(messages), payloads, userHeaders)
	}
	if _, builtIn := c.encryptor.(*iggcon.Aes256GcmEncryptor); builtIn {
		if err := checkAesSize(messages, command.Compresses(compression), checkSize); err != nil {
			return nil, err
		}
	}
	if err := checkSize(0, 0); err != nil {
		return nil, err
	}
	var payloads, userHeaders uint64
	var compressed []byte // reused, since S2 needs more room than its output takes
	encrypted := make([]iggcon.IggyMessage, 0, len(messages))
	for i := range messages {
		command.AssignMessageID(&messages[i].Header.Id)
		message := messages[i]
		payload, err := c.encrypt(ctx, transport, message.Payload)
		if err != nil {
			return nil, err
		}
		if err := callEnded(ctx, transport); err != nil {
			return nil, err
		}
		if len(payload) > iggcon.MaxPayloadSize {
			return nil, ierror.ErrTooBigMessagePayload
		}
		if command.Compresses(compression) {
			if compressed, err = command.CompressPayload(compression, compressed, payload); err != nil {
				return nil, err
			}
			if err := callEnded(ctx, transport); err != nil {
				return nil, err
			}
			payload = bytes.Clone(compressed)
		}
		message.Payload = payload
		message.Header.PayloadLength = uint32(len(payload))
		payloads += uint64(len(payload))
		if err := checkSize(payloads, userHeaders); err != nil {
			return nil, err
		}
		if len(message.UserHeaders) > 0 {
			headers, err := c.encrypt(ctx, transport, message.UserHeaders)
			if err != nil {
				return nil, err
			}
			if err := callEnded(ctx, transport); err != nil {
				return nil, err
			}
			if len(headers) > iggcon.MaxUserHeadersSize {
				return nil, ierror.ErrTooBigUserHeaders
			}
			message.UserHeaders = headers
			message.Header.UserHeaderLength = uint32(len(headers))
			userHeaders += uint64(len(headers))
			if err := checkSize(payloads, userHeaders); err != nil {
				return nil, err
			}
		}
		encrypted = append(encrypted, message)
	}
	if transport != nil {
		return transport.SendCompressedMessages(ctx, streamId, topicId, partitioning, encrypted)
	}
	return c.Client.SendMessages(ctx, streamId, topicId, partitioning, encrypted)
}

// callEnded fails once the sign-in or the context of a call has ended. The
// client of the protocol returns ErrTransientNotAccepted for a send whose
// context ends before it is written and for a poll that its context ends,
// which stored no offset, so this does too.
func callEnded(ctx context.Context, transport callTransport) error {
	if transport != nil {
		if err := transport.SessionErr(ctx); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return ierror.ErrTransientNotAccepted
	}
	return nil
}

// checkAesSize refuses a batch that is too long once encrypted before any of
// it is encrypted, since the output of the built-in encryptor has a known length.
// With compression, the total leaves out the payloads, whose sent length is not
// known yet.
func checkAesSize(messages []iggcon.IggyMessage, compresses bool, checkSize func(payloads, userHeaders uint64) error) error {
	var payloads, userHeaders uint64
	for i := range messages {
		payload := len(messages[i].Payload) + iggcon.Aes256GcmOverhead
		if payload > iggcon.MaxPayloadSize {
			return ierror.ErrTooBigMessagePayload
		}
		if !compresses {
			payloads += uint64(payload)
		}
		if len(messages[i].UserHeaders) > 0 {
			headers := len(messages[i].UserHeaders) + iggcon.Aes256GcmOverhead
			if headers > iggcon.MaxUserHeadersSize {
				return ierror.ErrTooBigUserHeaders
			}
			userHeaders += uint64(headers)
		}
	}
	return checkSize(payloads, userHeaders)
}

// encrypt gives a custom encryptor a copy of data, so it cannot change the
// caller's messages, and copies its result, so it can reuse its output buffer.
// The built-in one never writes to its input and returns a new slice.
func (c IggyClient) encrypt(ctx context.Context, transport callTransport, data []byte) ([]byte, error) {
	if _, builtIn := c.encryptor.(*iggcon.Aes256GcmEncryptor); builtIn {
		return c.encryptor.Encrypt(data)
	}
	return c.callCustom(ctx, transport, func() ([]byte, error) { return c.encryptor.Encrypt(bytes.Clone(data)) })
}

// decrypt copies the result of a custom encryptor, as encrypt does. The fields
// of a batch lie in one buffer, and Clip keeps an encryptor that appends to its
// input from writing over the next field.
func (c IggyClient) decrypt(ctx context.Context, transport callTransport, data []byte) ([]byte, error) {
	if _, builtIn := c.encryptor.(*iggcon.Aes256GcmEncryptor); builtIn {
		return c.encryptor.Decrypt(data)
	}
	return c.callCustom(ctx, transport, func() ([]byte, error) { return c.encryptor.Decrypt(slices.Clip(data)) })
}

// callCustom waits for its turn, runs call, which calls a custom encryptor, and
// copies its result before another call can overwrite it. call makes the copy of
// its input itself, so a call that waits holds none.
func (c IggyClient) callCustom(ctx context.Context, transport callTransport, call func() ([]byte, error)) ([]byte, error) {
	var sessionDone <-chan struct{}
	if transport != nil {
		sessionDone = transport.SessionDone(ctx)
	}
	select {
	case c.encryptorTurn <- struct{}{}:
	case <-ctx.Done():
		return nil, callEnded(ctx, transport)
	case <-sessionDone:
		return nil, transport.SessionErr(ctx)
	}
	defer func() { <-c.encryptorTurn }()
	// The call can end while it waits for its turn.
	if err := callEnded(ctx, transport); err != nil {
		return nil, err
	}
	result, err := call()
	if ended := callEnded(ctx, transport); ended != nil {
		return nil, ended
	}
	if err != nil {
		return nil, err
	}
	return bytes.Clone(result), nil
}

// PollMessages polls messages as the client of the protocol does. With an
// encryptor, it refuses CommitOnRead with ierror.ErrInvalidConfiguration, and
// returns the messages decrypted or fails with ierror.ErrCannotDecryptData.
// The request timeout of options covers decryption too: a poll whose context
// ends before the last message is decrypted fails with ierror.ErrTransientNotAccepted,
// and one whose sign-in ends before that fails with ierror.ErrUnauthenticated.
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
	if options.Commit.Kind == iggcon.CommitAuto {
		return nil, fmt.Errorf("%w: a client with an encryptor cannot use a partition reader; "+
			"use ManualCommit and store the offset after decrypting", ierror.ErrInvalidConfiguration)
	}
	if options.Commit.Kind == iggcon.CommitOnRead {
		return nil, fmt.Errorf("%w: the server would store the offset of messages that fail to decrypt; "+
			"poll with a manual commit and store the offset after decrypting", ierror.ErrInvalidConfiguration)
	}
	// The call keeps the sign-in it starts in until the last message is
	// decrypted, so it never returns messages of an ended one.
	transport, ok := c.Client.(callTransport)
	var cancel context.CancelFunc
	if ok {
		ctx, cancel = transport.DeferredContext(ctx, options.RequestTimeout())
	} else {
		ctx, cancel = context.WithTimeout(ctx, options.RequestTimeout())
	}
	defer cancel()
	polled, err := c.Client.PollMessages(ctx, streamId, topicId, partitionId, consumer, strategy, options)
	if err != nil {
		return nil, err
	}
	for i := range polled.Messages {
		if err := callEnded(ctx, transport); err != nil {
			return nil, err
		}
		message := &polled.Messages[i]
		payload, err := c.decrypt(ctx, transport, message.Payload)
		if ended := callEnded(ctx, transport); ended != nil {
			return nil, ended
		}
		if err != nil {
			return nil, fmt.Errorf("payload of the message at offset %d: %w", message.Header.Offset, err)
		}
		message.Payload = payload
		message.Header.PayloadLength = uint32(len(payload))
		if len(message.UserHeaders) > 0 {
			if err := callEnded(ctx, transport); err != nil {
				return nil, err
			}
			userHeaders, err := c.decrypt(ctx, transport, message.UserHeaders)
			if ended := callEnded(ctx, transport); ended != nil {
				return nil, ended
			}
			if err != nil {
				return nil, fmt.Errorf("user headers of the message at offset %d: %w", message.Header.Offset, err)
			}
			message.UserHeaders = userHeaders
			message.Header.UserHeaderLength = uint32(len(userHeaders))
		}
	}
	if err := callEnded(ctx, transport); err != nil {
		return nil, err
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
