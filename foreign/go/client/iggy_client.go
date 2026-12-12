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
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
)

type Options struct {
	protocol   iggcon.Protocol
	tcpOptions []tcp.Option
	logger     *slog.Logger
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

type IggyClient struct {
	iggcon.Client
}

// Unwrap is the client of the protocol, which a reader.PartitionReader reads through.
func (c *IggyClient) Unwrap() iggcon.Client { return c.Client }

// NewIggyClient creates the IggyClient instance without connecting.
// Call Connect to establish the connection to the server.
// If no Option is provided, NewIggyClient will create a default TCP client.
func NewIggyClient(options ...Option) (iggcon.Client, error) {
	opts := GetDefaultOptions()

	for _, opt := range options {
		opt(&opts)
	}

	var cli *tcp.IggyTcpClient
	switch opts.protocol {
	case iggcon.Tcp:
		cli = tcp.NewIggyTcpClient(opts.logger, opts.tcpOptions...)
	default:
		return nil, fmt.Errorf("unknown protocol type: %v", opts.protocol)
	}
	return &IggyClient{Client: cli}, nil
}

func (c *IggyClient) GetClusterMembersPage(ctx context.Context, query iggcon.PageQuery) (*iggcon.ClusterMembers, error) {
	cluster, ok := c.Client.(iggcon.ClusterClient)
	if !ok {
		return nil, errors.ErrUnsupported
	}
	return cluster.GetClusterMembersPage(ctx, query)
}

func (c *IggyClient) GetClusterOperation(ctx context.Context, selector iggcon.ClusterOperationSelector, query iggcon.PageQuery) (*iggcon.ClusterOperation, error) {
	cluster, ok := c.Client.(iggcon.ClusterClient)
	if !ok {
		return nil, errors.ErrUnsupported
	}
	return cluster.GetClusterOperation(ctx, selector, query)
}

func clusterMutation[T any](ctx context.Context, transport iggcon.Client, request T, call func(iggcon.ClusterClient, context.Context, T) (*iggcon.ClusterMutation, error)) (*iggcon.ClusterMutation, error) {
	cluster, ok := transport.(iggcon.ClusterClient)
	if !ok {
		return nil, errors.ErrUnsupported
	}
	return call(cluster, ctx, request)
}

func (c *IggyClient) AdmitClusterNode(ctx context.Context, request iggcon.AdmitClusterNode) (*iggcon.ClusterMutation, error) {
	return clusterMutation(ctx, c.Client, request, iggcon.ClusterClient.AdmitClusterNode)
}

func (c *IggyClient) CancelClusterOperation(ctx context.Context, request iggcon.CancelClusterOperation) (*iggcon.ClusterMutation, error) {
	return clusterMutation(ctx, c.Client, request, iggcon.ClusterClient.CancelClusterOperation)
}

func (c *IggyClient) MoveClusterPartition(ctx context.Context, request iggcon.MoveClusterPartition) (*iggcon.ClusterMutation, error) {
	return clusterMutation(ctx, c.Client, request, iggcon.ClusterClient.MoveClusterPartition)
}

func (c *IggyClient) EvacuateClusterNode(ctx context.Context, request iggcon.EvacuateClusterNode) (*iggcon.ClusterMutation, error) {
	return clusterMutation(ctx, c.Client, request, iggcon.ClusterClient.EvacuateClusterNode)
}

func (c *IggyClient) RedistributeClusterNodes(ctx context.Context, request iggcon.RedistributeClusterNodes) (*iggcon.ClusterMutation, error) {
	return clusterMutation(ctx, c.Client, request, iggcon.ClusterClient.RedistributeClusterNodes)
}

func (c *IggyClient) ReplaceClusterNode(ctx context.Context, request iggcon.ReplaceClusterNode) (*iggcon.ClusterMutation, error) {
	return clusterMutation(ctx, c.Client, request, iggcon.ClusterClient.ReplaceClusterNode)
}

func (c *IggyClient) MaintainClusterNode(ctx context.Context, request iggcon.MaintainClusterNode) (*iggcon.ClusterMutation, error) {
	return clusterMutation(ctx, c.Client, request, iggcon.ClusterClient.MaintainClusterNode)
}

func (c *IggyClient) PromoteMetadataVoters(ctx context.Context, request iggcon.PromoteMetadataVoters) (*iggcon.ClusterMutation, error) {
	return clusterMutation(ctx, c.Client, request, iggcon.ClusterClient.PromoteMetadataVoters)
}

func (c *IggyClient) RemoveMetadataVoter(ctx context.Context, request iggcon.RemoveMetadataVoter) (*iggcon.ClusterMutation, error) {
	return clusterMutation(ctx, c.Client, request, iggcon.ClusterClient.RemoveMetadataVoter)
}

func (c *IggyClient) ActivateRelease(ctx context.Context, request iggcon.ActivateRelease) (*iggcon.ClusterMutation, error) {
	return clusterMutation(ctx, c.Client, request, iggcon.ClusterClient.ActivateRelease)
}
