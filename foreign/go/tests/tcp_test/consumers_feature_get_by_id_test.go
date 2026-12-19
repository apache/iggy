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

var _ = ginkgo.Describe("GET CONSUMER GROUP BY ID:", func() {
	prefix := "GetConsumerGroup"
	ginkgo.When("User is logged in", func() {
		ginkgo.Context("and tries to get existing consumer group", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			topicId, _ := successfullyCreateTopic(streamId, client)
			groupId, name := successfullyCreateConsumer(streamId, topicId, client)
			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			topicIdentifier, _ := iggcon.NewIdentifier(topicId)
			groupIdentifier, _ := iggcon.NewIdentifier(groupId)
			group, err := client.GetConsumerGroup(context.Background(), streamIdentifier, topicIdentifier, groupIdentifier)

			itShouldNotReturnError(err)
			itShouldReturnSpecificConsumer(groupId, name, &group.ConsumerGroup)
		})

		ginkgo.Context("and tries to get consumer from non-existing stream", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)

			_, err := client.GetConsumerGroup(
				context.Background(),
				nonExistingStreamIdentifier(client),
				randomU32Identifier(),
				randomU32Identifier(),
			)

			// The server resolves the path outside in, so the stream is what
			// it reports as missing, not the group inside it.
			itShouldReturnSpecificError(err, ierror.ErrStreamIdNotFound)
		})

		ginkgo.Context("and tries to get consumer from non-existing topic", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			_, err := client.GetConsumerGroup(
				context.Background(),
				streamIdentifier,
				randomU32Identifier(),
				randomU32Identifier(),
			)

			// The topic is the outermost part of the path that is missing.
			itShouldReturnSpecificError(err, ierror.ErrTopicIdNotFound)
		})

		ginkgo.Context("and tries to get from non-existing consumer", func() {
			client := createAuthorizedConnection()
			defer closeClient(client)
			streamId, _ := successfullyCreateStream(prefix, client)
			defer deleteStreamAfterTests(streamId, client)
			topicId, _ := successfullyCreateTopic(streamId, client)
			streamIdentifier, _ := iggcon.NewIdentifier(streamId)
			topicIdentifier, _ := iggcon.NewIdentifier(topicId)
			_, err := client.GetConsumerGroup(
				context.Background(),
				streamIdentifier,
				topicIdentifier,
				randomU32Identifier(),
			)

			itShouldReturnSpecificError(err, ierror.ErrConsumerGroupIdNotFound)
		})
	})

	// ! TODO: review if needed to implement into sdk
	// When("User is not logged in", func() {
	// 	Context("and tries to get topic by id", func() {
	// 		client := createConnection()
	// 		_, err := client.GetConsumerGroupById(
	// 			iggcon.NewIdentifier(int(createRandomUInt32())),
	// 			iggcon.NewIdentifier(int(createRandomUInt32())),
	// 			iggcon.NewIdentifier(int(createRandomUInt32())))

	// 		itShouldReturnUnauthenticatedError(err)
	// 	})
	// })
})
