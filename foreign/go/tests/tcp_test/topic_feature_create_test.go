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

package tcp_test

import (
	"context"
	"math"

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/onsi/ginkgo/v2"
)

var _ = ginkgo.Describe("CREATE TOPIC:", func() {
	prefix := "CreateTopic"
	ginkgo.When("User is logged in", func() {
		ginkgo.Context("and tries to create topic unique name and id", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			name := createRandomString(32)
			defer deleteStreamAfterTests(streamId, client)
			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			partitions := uint32(2)
			expiry := iggcon.Millisecond
			maxTopicSize := uint64(math.MaxUint64)
			_, err := client.CreateTopic(
				context.Background(),
				streamIdentifier,
				name,
				&iggcon.TopicOptions{PartitionsCount: &partitions, MessageExpiry: &expiry, MaxTopicSize: &maxTopicSize})

			itShouldNotReturnError(err)
		})

		ginkgo.Context("and tries to create topic for a non existing stream", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			name := createRandomString(32)
			streamIdentifier := nonExistingStreamIdentifier(client)
			partitions := uint32(2)
			expiry := iggcon.Millisecond
			maxTopicSize := uint64(math.MaxUint64)
			_, err := client.CreateTopic(
				context.Background(),
				streamIdentifier,
				name,
				&iggcon.TopicOptions{PartitionsCount: &partitions, MessageExpiry: &expiry, MaxTopicSize: &maxTopicSize})

			itShouldReturnSpecificError(err, ierror.ErrStreamIdNotFound)
		})

		ginkgo.Context("and tries to create topic with duplicate topic name", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			_, name := successfullyCreateTopic(streamId, client)

			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			partitions := uint32(2)
			maxTopicSize := uint64(math.MaxUint64)
			_, err := client.CreateTopic(
				context.Background(),
				streamIdentifier,
				name,
				&iggcon.TopicOptions{PartitionsCount: &partitions, MaxTopicSize: &maxTopicSize})
			itShouldReturnSpecificError(err, ierror.ErrTopicNameAlreadyExists)
		})

		ginkgo.Context("and tries to create topic with name that's over 255 characters", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)

			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			partitions := uint32(2)
			maxTopicSize := uint64(math.MaxUint64)
			_, err := client.CreateTopic(
				context.Background(),
				streamIdentifier,
				createRandomString(256),
				&iggcon.TopicOptions{PartitionsCount: &partitions, MaxTopicSize: &maxTopicSize})

			itShouldReturnSpecificError(err, ierror.ErrInvalidTopicName)
		})
	})

	ginkgo.When("User is not logged in", func() {
		ginkgo.Context("and tries to create topic", func() {
			client := createClient()
			defer closeClient(client)
			streamIdentifier, _ := iggcon.NewIdentifier[uint32](10)
			partitions := uint32(2)
			maxTopicSize := uint64(math.MaxUint64)
			_, err := client.CreateTopic(
				context.Background(),
				streamIdentifier,
				"name",
				&iggcon.TopicOptions{PartitionsCount: &partitions, MaxTopicSize: &maxTopicSize})

			itShouldReturnUnauthenticatedError(err)
		})
	})
})
