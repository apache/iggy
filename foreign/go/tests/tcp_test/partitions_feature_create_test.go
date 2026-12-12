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

	iggcon "github.com/apache/iggy/foreign/go/contracts"
	ierror "github.com/apache/iggy/foreign/go/errors"
	"github.com/onsi/ginkgo/v2"
)

var _ = ginkgo.Describe("CREATE PARTITION:", func() {
	prefix := "CreatePartitions"
	ginkgo.When("User is logged in", func() {
		ginkgo.Context("and tries to create partitions for existing stream", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			topicId, _ := successfullyCreateTopic(streamId, client)
			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			topicIdentifier, _ := iggcon.NewIdentifier(topicId)
			partitionsCount := uint32(10)
			err := client.CreatePartitions(
				context.Background(),
				streamIdentifier,
				topicIdentifier,
				partitionsCount,
			)

			itShouldNotReturnError(err)
			itShouldHaveExpectedNumberOfPartitions(streamId, topicId, partitionsCount+2, client)
		})

		ginkgo.Context("and tries to create partitions for a non existing stream", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			err := client.CreatePartitions(
				context.Background(),
				nonExistingStreamIdentifier(client),
				randomU32Identifier(),
				10,
			)

			itShouldReturnSpecificError(err, ierror.ErrStreamIdNotFound)
		})

		ginkgo.Context("and tries to create partitions for a non existing topic", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			err := client.CreatePartitions(
				context.Background(),
				streamIdentifier,
				randomU32Identifier(),
				10,
			)

			itShouldReturnSpecificError(err, ierror.ErrTopicIdNotFound)
		})
	})

	ginkgo.When("User is not logged in", func() {
		ginkgo.Context("and tries to create partitions", func() {
			client := createClient()
			defer closeClient(client)
			err := client.CreatePartitions(
				context.Background(),
				randomU32Identifier(),
				randomU32Identifier(),
				10,
			)

			itShouldReturnUnauthenticatedError(err)
		})
	})
})
