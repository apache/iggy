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
	"encoding"
	"errors"

	binaryserialization "github.com/apache/iggy/foreign/go/binary_serialization"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/apache/iggy/foreign/go/internal/command"
)

func (c *IggyTcpClient) GetClusterMetadata(ctx context.Context) (*iggcon.ClusterMetadata, error) {
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	ctx, cancel := c.operationContext(ctx)
	defer cancel()
	for {
		// The fence refuses a roster that a session change overtook, so it is
		// taken only after a running recovery, and a recovery that overtakes
		// the read starts it again under the new session.
		if err := c.waitForRecovery(ctx); err != nil {
			return nil, err
		}
		c.mtx.Lock()
		fence := c.sessionFence
		c.mtx.Unlock()
		body, err := c.do(ctx, &command.GetClusterMetadata{})
		if err != nil {
			return nil, err
		}
		var metadata iggcon.ClusterMetadata
		if err = metadata.UnmarshalBinary(body); err != nil {
			return nil, err
		}
		err = c.installRoster(fence, &metadata)
		if err == nil {
			return &metadata, nil
		}
		if !c.sessionRecovers(ctx, err) {
			return nil, err
		}
	}
}

func (c *IggyTcpClient) GetClusterIdentity(ctx context.Context) (*iggcon.ClusterIdentity, error) {
	body, err := c.do(ctx, &command.GetClusterIdentity{})
	if err != nil {
		return nil, err
	}
	var identity iggcon.ClusterIdentity
	if err = identity.UnmarshalBinary(body); err != nil {
		return nil, err
	}
	return &identity, nil
}

func (c *IggyTcpClient) GetClusterMembersPage(ctx context.Context, query iggcon.PageQuery) (*iggcon.ClusterMembers, error) {
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	body, err := query.AppendBinary(nil)
	if err != nil {
		return nil, err
	}
	response, err := c.do(ctx, rawRequest{code: command.GetClusterMembersCode, payload: body})
	if err != nil {
		return nil, err
	}
	return binaryserialization.DeserializeClusterMembers(response)
}

func (c *IggyTcpClient) GetClusterOperation(ctx context.Context, selector iggcon.ClusterOperationSelector, query iggcon.PageQuery) (*iggcon.ClusterOperation, error) {
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	selection, err := selector.MarshalBinary()
	if err != nil {
		return nil, err
	}
	frame, err := query.AppendBinary(append(reserveHeader(nil), selection...))
	if err != nil {
		return nil, err
	}
	var protocol uint32
	response, err := c.driveWithProtocol(ctx, command.GetClusterOperationCode, nil, frame, nil, nil, &protocol)
	if err != nil {
		return nil, err
	}
	return binaryserialization.DeserializeClusterOperation(response, protocol)
}

func (c *IggyTcpClient) AdmitClusterNode(ctx context.Context, request iggcon.AdmitClusterNode) (*iggcon.ClusterMutation, error) {
	return c.manageCluster(ctx, request)
}

func (c *IggyTcpClient) CancelClusterOperation(ctx context.Context, request iggcon.CancelClusterOperation) (*iggcon.ClusterMutation, error) {
	return c.manageCluster(ctx, request)
}

func (c *IggyTcpClient) MoveClusterPartition(ctx context.Context, request iggcon.MoveClusterPartition) (*iggcon.ClusterMutation, error) {
	return c.manageCluster(ctx, request)
}

func (c *IggyTcpClient) EvacuateClusterNode(ctx context.Context, request iggcon.EvacuateClusterNode) (*iggcon.ClusterMutation, error) {
	return c.manageCluster(ctx, request)
}

func (c *IggyTcpClient) RedistributeClusterNodes(ctx context.Context, request iggcon.RedistributeClusterNodes) (*iggcon.ClusterMutation, error) {
	return c.manageCluster(ctx, request)
}

func (c *IggyTcpClient) ReplaceClusterNode(ctx context.Context, request iggcon.ReplaceClusterNode) (*iggcon.ClusterMutation, error) {
	return c.manageCluster(ctx, request)
}

func (c *IggyTcpClient) MaintainClusterNode(ctx context.Context, request iggcon.MaintainClusterNode) (*iggcon.ClusterMutation, error) {
	return c.manageCluster(ctx, request)
}

func (c *IggyTcpClient) PromoteMetadataVoters(ctx context.Context, request iggcon.PromoteMetadataVoters) (*iggcon.ClusterMutation, error) {
	return c.manageCluster(ctx, request)
}

func (c *IggyTcpClient) RemoveMetadataVoter(ctx context.Context, request iggcon.RemoveMetadataVoter) (*iggcon.ClusterMutation, error) {
	return c.manageCluster(ctx, request)
}

func (c *IggyTcpClient) ActivateRelease(ctx context.Context, request iggcon.ActivateRelease) (*iggcon.ClusterMutation, error) {
	return c.manageCluster(ctx, request)
}

func (c *IggyTcpClient) manageCluster(ctx context.Context, request encoding.BinaryMarshaler) (*iggcon.ClusterMutation, error) {
	if ctx == nil {
		return nil, ierror.ErrNilContext
	}
	body, err := request.MarshalBinary()
	if err != nil {
		return nil, err
	}
	response, err := c.do(ctx, rawRequest{code: command.ManageClusterCode, payload: body})
	if err != nil {
		return nil, err
	}
	return binaryserialization.DeserializeClusterMutation(response)
}

func (c *IggyTcpClient) RetireGeoOrigin(ctx context.Context, origin string) error {
	_, err := c.do(ctx, &command.RetireGeoOrigin{Origin: origin})
	return err
}

func (c *IggyTcpClient) refreshRoster(ctx context.Context, link *tcpLink) error {
	_, err := c.refreshRosterMetadata(ctx, link)
	return err
}

func (c *IggyTcpClient) refreshRosterMetadata(ctx context.Context, link *tcpLink) (*iggcon.ClusterMetadata, error) {
	if link == nil {
		link = c.links.any()
	}
	if link == nil {
		return nil, ierror.ErrTransientNotAccepted
	}
	c.mtx.Lock()
	fence := c.sessionFence
	c.mtx.Unlock()
	body, err := c.readOnLink(ctx, link, command.GetClusterMetadataCode, nil, nil)
	if err != nil {
		return nil, err
	}
	var metadata iggcon.ClusterMetadata
	if err = metadata.UnmarshalBinary(body); err != nil {
		return nil, err
	}
	if err = c.installRoster(fence, &metadata); err != nil {
		return nil, err
	}
	return &metadata, nil
}

func rosterLeader(metadata *iggcon.ClusterMetadata) (uint8, bool) {
	if metadata == nil {
		return 0, false
	}
	var leader uint8
	found := false
	for _, node := range metadata.Nodes {
		if node.Endpoints.Tcp == 0 || node.Status != iggcon.Healthy {
			continue
		}
		if node.Role == iggcon.RoleLeader {
			if found {
				return 0, false
			}
			leader = node.ReplicaID
			found = true
		}
	}
	return leader, found
}

type rosterWalkFlight struct {
	ctx         context.Context
	cancel      context.CancelFunc
	waiters     int
	done        chan struct{}
	err         error
	winningLink *tcpLink
}

// refreshRosterWalk queries ready links in cursor order with a per-node
// timeout, stopping as soon as accept reports true (or after the first good
// roster when accept is nil). When wake closes and ready becomes true, the
// current per-node read is cancelled early so the caller can use the link.
// Concurrent walks with no deprioritized links share one in-flight walk.
func (c *IggyTcpClient) refreshRosterWalk(ctx context.Context, deprioritized map[*tcpLink]struct{}, wake <-chan struct{}, ready, accept func() bool) error {
	if ready != nil && ready() {
		return nil
	}
	if len(deprioritized) > 0 {
		_, err := c.runRosterWalk(ctx, deprioritized, wake, ready, accept)
		return err
	}
	slot := 0
	if accept != nil {
		slot = 1
	}
	c.rosterWalkMu.Lock()
	flight := c.rosterWalk[slot]
	started := false
	if flight == nil {
		walkCtx, walkCancel := context.WithCancel(c.closeCtx)
		flight = &rosterWalkFlight{
			ctx:    walkCtx,
			cancel: walkCancel,
			done:   make(chan struct{}),
		}
		c.rosterWalk[slot] = flight
		started = true
	}
	flight.waiters++
	c.rosterWalkMu.Unlock()
	if started {
		go func() {
			winning, err := c.runRosterWalk(flight.ctx, nil, nil, nil, accept)
			flight.winningLink = winning
			flight.err = err
			c.rosterWalkMu.Lock()
			if c.rosterWalk[slot] == flight {
				c.rosterWalk[slot] = nil
			}
			c.rosterWalkMu.Unlock()
			close(flight.done)
		}()
	}
	defer func() {
		c.rosterWalkMu.Lock()
		flight.waiters--
		last := flight.waiters == 0
		if last {
			if c.rosterWalk[slot] == flight {
				c.rosterWalk[slot] = nil
			}
			flight.cancel()
		}
		c.rosterWalkMu.Unlock()
		if last {
			<-flight.done
		}
	}()
	w := wake
	for {
		if ready != nil && ready() {
			return nil
		}
		select {
		case <-flight.done:
			if ready != nil && !ready() && accept == nil && flight.winningLink != nil {
				c.links.advanceRosterCursor(flight.winningLink)
			}
			if ready != nil && ready() {
				return nil
			}
			return flight.err
		case <-ctx.Done():
			return ierror.ErrTransientNotAccepted
		case <-w:
			w = c.links.nextReadyLink()
		}
	}
}

func (c *IggyTcpClient) runRosterWalk(ctx context.Context, deprioritized map[*tcpLink]struct{}, wake <-chan struct{}, ready, accept func() bool) (*tcpLink, error) {
	candidates := c.links.rosterCandidates(deprioritized)
	if len(candidates) == 0 {
		return nil, ierror.ErrTransientNotAccepted
	}
	var lastErr error = ierror.ErrTransientNotAccepted
	succeeded := false
	var winning *tcpLink
	for _, link := range candidates {
		if ready != nil && ready() {
			return winning, nil
		}
		if ctx.Err() != nil {
			if succeeded {
				return winning, nil
			}
			return nil, ierror.ErrTransientNotAccepted
		}
		attemptCtx, cancelAttempt := context.WithTimeout(ctx, partitionLookupTimeout)
		var stopWake chan struct{}
		if wake != nil && ready != nil {
			stopWake = make(chan struct{})
			go func() {
				w := wake
				for {
					if ready() {
						cancelAttempt()
						return
					}
					select {
					case <-w:
						w = c.links.nextReadyLink()
					case <-stopWake:
						return
					}
				}
			}()
		}
		err := c.refreshRoster(attemptCtx, link)
		if stopWake != nil {
			close(stopWake)
		}
		timedOut := err != nil && ctx.Err() == nil && errors.Is(attemptCtx.Err(), context.DeadlineExceeded)
		cancelAttempt()
		if err == nil {
			succeeded = true
			winning = link
			if accept == nil {
				if ready != nil && !ready() {
					c.links.advanceRosterCursor(link)
				}
				return winning, nil
			}
			if accept() {
				return winning, nil
			}
			c.links.advanceRosterCursor(link)
			continue
		}
		if ready != nil && ready() {
			return winning, nil
		}
		lastErr = err
		if isSessionError(err) && !errors.Is(err, ierror.ErrStaleClient) {
			return nil, err
		}
		c.links.advanceRosterCursor(link)
		if timedOut && linkReady(link) {
			c.links.invalidateMetadataPrimary(link)
		}
	}
	if succeeded {
		return winning, nil
	}
	return nil, lastErr
}

// installRoster installs metadata read under the session of fence, unless a
// session change overtook that read.
func (c *IggyTcpClient) installRoster(fence uint64, metadata *iggcon.ClusterMetadata) error {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.sessionFence != fence {
		return ierror.ErrUnauthenticated
	}
	return c.links.install(metadata)
}
