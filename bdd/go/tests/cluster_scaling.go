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

package tests

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/apache/iggy/bdd/go/tests/env"
	"github.com/apache/iggy/foreign/go/client"
	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	"github.com/cucumber/godog"
)

type clusterScalingSteps struct {
	client interface {
		iggcon.Client
		iggcon.ClusterClient
	}
	members  []iggcon.ClusterMember
	revision uint64
	request  iggcon.MaintainClusterNode
	receipt  *iggcon.ClusterMutation
}

func initClusterScalingScenario(scenario *godog.ScenarioContext) {
	steps := &clusterScalingSteps{}
	scenario.Step("^I am authenticated on the cluster leader$", steps.login)
	scenario.Step("^I read cluster members one at a time$", steps.readMembers)
	scenario.Step("^I should see voters 0 and 1 in order with bound storage$", steps.checkVoters)
	scenario.Step("^I request maintenance for node 1 at the observed revision$", steps.maintain)
	scenario.Step("^replaying the request should return the same operation$", steps.replay)
	scenario.Step("^the active operation should show maintenance on node 1$", steps.active)
	scenario.Step("^I cancel the maintenance operation$", steps.cancel)
	scenario.Step("^the operation should be cancelled$", steps.cancelled)
	scenario.After(func(ctx context.Context, _ *godog.Scenario, _ error) (context.Context, error) {
		if steps.client != nil {
			return ctx, steps.client.Close()
		}
		return ctx, nil
	})
}

func (steps *clusterScalingSteps) login(ctx context.Context) error {
	cli, err := client.NewIggyClient(client.WithTcp(tcp.WithServerAddress(env.LeaderAddress())))
	if err != nil {
		return err
	}
	managed, ok := cli.(interface {
		iggcon.Client
		iggcon.ClusterClient
	})
	if !ok {
		return fmt.Errorf("client does not support cluster management")
	}
	steps.client = managed
	if err := cli.Connect(ctx); err != nil {
		return err
	}
	username, password := env.RootCredentials()
	_, err = cli.LoginUser(ctx, username, password)
	return err
}

func (steps *clusterScalingSteps) readMembers(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	for {
		query := iggcon.PageQuery{Limit: 1}
		first, err := steps.client.GetClusterMembersPage(ctx, query)
		if err != nil {
			return err
		}
		query.Cursor = first.Members.Next
		if query.Cursor == nil || len(first.Members.Items) != 1 {
			return fmt.Errorf("expected a single member and cursor on the first page")
		}
		last, err := steps.client.GetClusterMembersPage(ctx, query)
		if err != nil {
			return err
		}
		if first.ClusterID != last.ClusterID || last.Members.Next != nil || len(last.Members.Items) != 1 {
			return fmt.Errorf("expected the last voter of the same cluster")
		}
		if first.Revision == last.Revision && !first.Members.Items[0].StorageIncarnation.IsZero() && !last.Members.Items[0].StorageIncarnation.IsZero() {
			steps.members = append(first.Members.Items, last.Members.Items...)
			steps.revision = first.Revision
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (steps *clusterScalingSteps) checkVoters() error {
	for slot, member := range steps.members {
		if int(member.NodeID) != slot || member.CommittedRole != iggcon.ClusterCommittedRoleVoter || member.StorageIncarnation.IsZero() {
			return fmt.Errorf("expected a bound voter at slot %d, received %+v", slot, member)
		}
	}
	return nil
}

func (steps *clusterScalingSteps) maintain(ctx context.Context) error {
	steps.request = iggcon.MaintainClusterNode{RequestID: iggcon.NewClusterRequestID(), ExpectedRevision: steps.revision, NodeID: 1}
	receipt, err := steps.client.MaintainClusterNode(ctx, steps.request)
	if err != nil {
		return err
	}
	if receipt.Existing || receipt.NodeID != 1 {
		return fmt.Errorf("expected new maintenance for voter 1, received %+v", receipt)
	}
	steps.receipt = receipt
	return nil
}

func (steps *clusterScalingSteps) replay(ctx context.Context) error {
	replayed, err := steps.client.MaintainClusterNode(ctx, steps.request)
	if err != nil {
		return err
	}
	expected := *steps.receipt
	expected.Existing = true
	if *replayed != expected {
		return fmt.Errorf("expected replay %+v, received %+v", expected, replayed)
	}
	return nil
}

func (steps *clusterScalingSteps) active(ctx context.Context) error {
	operation, err := steps.client.GetClusterOperation(ctx, iggcon.ClusterOperationSelector{}, iggcon.NewPageQuery())
	if err != nil {
		return err
	}
	if operation.OperationID != steps.receipt.OperationID || operation.RequestID != steps.request.RequestID ||
		operation.Kind != iggcon.ClusterOperationKindMaintenance || operation.State != iggcon.ClusterOperationStateInProgress ||
		operation.NodeID != 1 || operation.Placement == nil || !slices.Equal(operation.Placement.SubjectNodes, []uint8{1}) {
		return fmt.Errorf("unexpected maintenance status %+v", operation)
	}
	return nil
}

func (steps *clusterScalingSteps) cancel(ctx context.Context) error {
	receipt, err := steps.client.CancelClusterOperation(ctx, iggcon.CancelClusterOperation{
		RequestID: iggcon.NewClusterRequestID(), ExpectedRevision: steps.receipt.Revision, OperationID: steps.receipt.OperationID,
	})
	if err != nil {
		return err
	}
	if receipt.OperationID != steps.receipt.OperationID {
		return fmt.Errorf("unexpected cancelled operation %d", receipt.OperationID)
	}
	return nil
}

func (steps *clusterScalingSteps) cancelled(ctx context.Context) error {
	selector := iggcon.ClusterOperationSelector{OperationID: &steps.receipt.OperationID}
	operation, err := steps.client.GetClusterOperation(ctx, selector, iggcon.NewPageQuery())
	if err != nil {
		return err
	}
	if operation.State != iggcon.ClusterOperationStateCancelled || operation.Placement == nil ||
		operation.Placement.Phase != iggcon.ClusterPlacementPhaseCancelled || operation.Placement.Cancellable {
		return fmt.Errorf("expected cancelled operation, received %+v", operation)
	}
	return nil
}
