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
	"errors"
	"fmt"

	"github.com/apache/iggy/bdd/go/tests/env"
	"github.com/apache/iggy/foreign/go/client"
	"github.com/apache/iggy/foreign/go/client/tcp"
	iggcon "github.com/apache/iggy/foreign/go/contracts"
	"github.com/cucumber/godog"
)

type resourceOptionsCtxKey struct{}

type resourceOptionsCtx struct {
	client   iggcon.Client
	streamId *uint32
	topicId  *uint32
}

func getResourceOptionsCtx(ctx context.Context) *resourceOptionsCtx {
	return ctx.Value(resourceOptionsCtxKey{}).(*resourceOptionsCtx)
}

type resourceOptionsSteps struct{}

func (resourceOptionsSteps) givenRunningServer(context.Context) error {
	return nil
}

func (resourceOptionsSteps) givenAuthenticationAsRoot(ctx context.Context) error {
	state := getResourceOptionsCtx(ctx)
	iggyClient, err := client.NewIggyClient(client.WithTcp(tcp.WithServerAddress(env.ServerAddress())))
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}
	if err = iggyClient.Connect(ctx); err != nil {
		return fmt.Errorf("connect client: %w", err)
	}
	username, password := env.RootCredentials()
	if _, err = iggyClient.LoginUser(ctx, username, password); err != nil {
		return fmt.Errorf("authenticate client: %w", err)
	}
	state.client = iggyClient
	return nil
}

func (resourceOptionsSteps) createStream(ctx context.Context, name string) error {
	state := getResourceOptionsCtx(ctx)
	stream, err := state.client.CreateStream(ctx, name, nil)
	if err != nil {
		return fmt.Errorf("create stream %s: %w", name, err)
	}
	state.streamId = &stream.Id
	return nil
}

func (resourceOptionsSteps) whenCreateTopic(ctx context.Context, name string, partitions uint32) error {
	state := getResourceOptionsCtx(ctx)
	expiry := iggcon.IggyExpiryNeverExpire
	topic, err := state.client.CreateTopic(ctx, streamIdentifier(state), name,
		&iggcon.TopicOptions{PartitionsCount: &partitions, MessageExpiry: &expiry})
	if err != nil {
		return fmt.Errorf("create topic %s: %w", name, err)
	}
	state.topicId = &topic.Id
	return nil
}

// resourceOptionsCleanup deletes the stream a scenario created and closes its
// client.
func resourceOptionsCleanup(ctx context.Context, _ *godog.Scenario, scenarioError error) (context.Context, error) {
	state := getResourceOptionsCtx(ctx)
	if state.client == nil {
		return ctx, scenarioError
	}
	if state.streamId != nil {
		scenarioError = errors.Join(scenarioError, state.client.DeleteStream(ctx, streamIdentifier(state)))
	}
	return ctx, errors.Join(scenarioError, state.client.Close())
}

func streamIdentifier(state *resourceOptionsCtx) iggcon.Identifier {
	identifier, _ := iggcon.NewIdentifier(*state.streamId)
	return identifier
}

func topicIdentifier(state *resourceOptionsCtx) iggcon.Identifier {
	identifier, _ := iggcon.NewIdentifier(*state.topicId)
	return identifier
}
